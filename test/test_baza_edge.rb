# frozen_string_literal: true

# SPDX-FileCopyrightText: Copyright (c) 2024-2026 Zerocracy
# SPDX-License-Identifier: MIT

require 'factbase'
require 'loog'
require 'net/http'
require 'qbash'
require 'random-port'
require 'securerandom'
require 'shellwords'
require 'socket'
require 'stringio'
require 'uri'
require 'webrick'
require_relative 'test__helper'

require_relative '../lib/baza-rb'
require_relative '../lib/baza-rb/fake'

# Edge case tests using WebMock for implementation-specific behavior.
# Author:: Yegor Bugayenko (yegor256@gmail.com)
# Copyright:: Copyright (c) 2024-2026 Yegor Bugayenko
# License:: MIT
class TestBazaRbEdge < Minitest::Test
  def test_stdout_counts_empty_lines_in_the_log
    WebMock.disable_net_connect!
    { "first\n\n" => 2, "\n" => 1, 'last' => 1, '' => 0 }.each do |body, count|
      stub_request(:get, 'https://example.org/stdout/17.txt').to_return(body:)
      log = Loog::Buffer.new
      assert_equal(body, BazaRb.new('example.org', 443, '000', loog: log).stdout(17))
      assert_includes(log.to_s, "has #{count} #{count == 1 ? 'line' : 'lines'}")
    end
  end

  def test_recent_rejects_malformed_job_id
    WebMock.disable_net_connect!
    ['', 'error', '<html>error</html>', '12junk', '0', '-1', '1.5', '1_2', '0x10', "12\n"].each do |body|
      stub_request(:get, 'https://example.org/recent/test-job.txt').to_return(body:)
      assert_equal(
        'Invalid recent job ID response: expected a positive decimal ID',
        assert_raises(RuntimeError) { fake_baza.recent('test-job') }.message
      )
    end
  end

  def test_recent_reads_positive_decimal_job_id
    WebMock.disable_net_connect!
    ['1', '124', '9' * 100].each do |body|
      stub_request(:get, 'https://example.org/recent/test-job.txt').to_return(body:)
      assert_equal(Integer(body, 10), fake_baza.recent('test-job'))
    end
  end

  def test_exit_code_rejects_malformed_response
    WebMock.disable_net_connect!
    ['', 'error', '<html>error</html>', '0junk', '1.5', '1_2', '0x10', "0\n"].each do |body|
      stub_request(:get, 'https://example.org/exit/42.txt').to_return(body:)
      assert_equal(
        'Invalid exit code response: expected a decimal integer',
        assert_raises(RuntimeError) { fake_baza.exit_code(42) }.message
      )
    end
  end

  def test_exit_code_reads_decimal_integer
    WebMock.disable_net_connect!
    ['0', '1', '255', '-1'].each do |body|
      stub_request(:get, 'https://example.org/exit/42.txt').to_return(body:)
      assert_equal(Integer(body, 10), fake_baza.exit_code(42))
    end
  end

  def test_balance_rejects_empty_response
    WebMock.disable_net_connect!
    stub_request(:get, 'https://example.org:443/account/balance').to_return(body: '')
    assert_equal(
      'invalid balance response from /account/balance: expected a finite number',
      assert_raises(RuntimeError) { fake_baza.balance }.message
    )
  end

  def test_balance_rejects_whitespace_response
    WebMock.disable_net_connect!
    stub_request(:get, 'https://example.org:443/account/balance').to_return(body: " \t\n")
    assert_equal(
      'invalid balance response from /account/balance: expected a finite number',
      assert_raises(RuntimeError) { fake_baza.balance }.message
    )
  end

  def test_balance_rejects_nonnumeric_response
    WebMock.disable_net_connect!
    stub_request(:get, 'https://example.org:443/account/balance').to_return(body: 'not a number')
    assert_equal(
      'invalid balance response from /account/balance: expected a finite number',
      assert_raises(RuntimeError) { fake_baza.balance }.message
    )
  end

  def test_balance_rejects_numeric_prefix_with_garbage
    WebMock.disable_net_connect!
    stub_request(:get, 'https://example.org:443/account/balance').to_return(body: '1.23garbage')
    assert_equal(
      'invalid balance response from /account/balance: expected a finite number',
      assert_raises(RuntimeError) { fake_baza.balance }.message
    )
  end

  def test_balance_rejects_positive_infinity
    WebMock.disable_net_connect!
    stub_request(:get, 'https://example.org:443/account/balance').to_return(body: '1e309')
    assert_equal(
      'invalid balance response from /account/balance: expected a finite number',
      assert_raises(RuntimeError) { fake_baza.balance }.message
    )
  end

  def test_balance_rejects_negative_infinity
    WebMock.disable_net_connect!
    stub_request(:get, 'https://example.org:443/account/balance').to_return(body: '-1e309')
    assert_equal(
      'invalid balance response from /account/balance: expected a finite number',
      assert_raises(RuntimeError) { fake_baza.balance }.message
    )
  end

  def test_balance_accepts_numeric_responses
    WebMock.disable_net_connect!
    [
      ['0', 0.0],
      ['-3.5', -3.5],
      ['42.33', 42.33],
      ['+2.5', 2.5],
      ['1e2', 100.0],
      [" \t1.25\n", 1.25]
    ].each do |body, balance|
      stub_request(:get, 'https://example.org:443/account/balance').to_return(body:)
      assert_in_delta(balance, fake_baza.balance)
    end
  end

  def test_durable_place
    WebMock.disable_net_connect!
    [fake_baza(compress: true), fake_baza(compress: false)].each do |baza|
      stub_request(:get, 'https://example.org/csrf').to_return(body: 'token')
      stub_request(:post, 'https://example.org/durable-place').to_return(
        status: 302, headers: { 'X-Zerocracy-DurableId' => '42' }
      )
      stub_request(:post, %r{https://example\.org/durables/42/lock}).to_return(status: 302)
      stub_request(:post, %r{https://example\.org/durables/42/unlock}).to_return(status: 302)
      stub_request(:put, 'https://example.org/durables/42')
        .with(headers: { 'X-Zerocracy-Chunk' => '0' })
        .to_return(status: 200)
      stub_request(:put, 'https://example.org/durables/42')
        .with(headers: { 'X-Zerocracy-Chunk' => '1' })
        .to_return(status: 200)
      stub_request(:put, 'https://example.org/durables/42')
        .with(headers: { 'X-Zerocracy-Chunk' => '2' })
        .to_return(status: 200)
      Dir.mktmpdir do |dir|
        file = File.join(dir, 'test.bin')
        File.binwrite(file, 'hello, world!')
        assert_equal(42, baza.durable_place('simple', file))
      end
    end
  end

  def test_durable_place_empty_file_parity
    WebMock.disable_net_connect!
    stub_request(:get, 'https://example.org/csrf').to_return(body: 'token')
    stub_request(:post, 'https://example.org/durable-place').to_return(
      status: 302, headers: { 'X-Zerocracy-DurableId' => '42' }
    )
    Dir.mktmpdir do |dir|
      file = File.join(dir, 'empty.bin')
      File.binwrite(file, '')
      assert_equal(42, fake_baza.durable_place('simple', file))
      fake = BazaRb::Fake.new
      assert_equal(42, fake.durable_place('simple', file))
      fake.durable_save(42, file)
      assert_equal(
        'The file must exist',
        assert_raises(RuntimeError) do
          fake.durable_place('simple', File.join(dir, 'absent.bin'))
        end.message
      )
    end
  end

  def test_durable_save_rejects_absent_file
    file = File.join(Dir.mktmpdir, 'absent.bin')
    assert_equal(
      'The file must exist',
      assert_raises(RuntimeError) { BazaRb::Fake.new.durable_save(42, file) }.message
    )
    assert_equal(
      'The file must exist',
      assert_raises(RuntimeError) { BazaRb::Fake.new.durable_place('simple', file) }.message
    )
  end

  def test_durable_place_raises_when_pname_is_invalid
    assert_includes(
      assert_raises(RuntimeError) { fake_baza.durable_place('INVALID', '/tmp/x') }.message,
      'is not valid'
    )
  end

  def test_durable_place_raises_when_pname_is_too_long
    assert_includes(
      assert_raises(RuntimeError) { fake_baza.durable_place('a' * 33, '/tmp/x') }.message,
      'is too long'
    )
  end

  def test_durable_find_raises_when_pname_is_invalid
    assert_includes(assert_raises(RuntimeError) { fake_baza.durable_find('BAD!', 'file') }.message, 'is not valid')
  end

  def test_durable_find_rejects_malformed_id
    WebMock.disable_net_connect!
    invalid = ['', 'not-an-id', '12junk', '0', '-1', '+1', ' 12', "12\n", '012', '1_2', '0x10']
    responses = invalid.dup
    stub_request(:get, 'https://example.org:443/durable-find')
      .with(query: { 'file' => 'artifact.zip', 'pname' => 'valid-job' })
      .to_return { { status: 200, body: responses.shift } }
    invalid.each do |body|
      assert_equal(
        'Invalid durable ID response at GET /durable-find with HTTP 200: ' \
        "#{body.inspect} (expected a positive decimal ID)",
        assert_raises(RuntimeError) { fake_baza.durable_find('valid-job', 'artifact.zip') }.message
      )
    end
    assert_empty(responses)
  end

  def test_durable_find_accepts_positive_id
    WebMock.disable_net_connect!
    ids = ['1', '32', '9' * 100]
    responses = ids.dup
    stub_request(:get, 'https://example.org:443/durable-find')
      .with(query: { 'file' => 'artifact.zip', 'pname' => 'valid-job' })
      .to_return { { status: 200, body: responses.shift } }
    expected = [1, 32, Integer(ids.last, 10)]
    ids.each_with_index do |_body, index|
      assert_equal(expected[index], fake_baza.durable_find('valid-job', 'artifact.zip'))
    end
    assert_empty(responses)
  end

  def test_durable_find_returns_nil_when_missing
    WebMock.disable_net_connect!
    stub_request(:get, 'https://example.org:443/durable-find')
      .with(query: { 'file' => 'artifact.zip', 'pname' => 'valid-job' })
      .to_return(status: 404)
    assert_nil(fake_baza.durable_find('valid-job', 'artifact.zip'))
  end

  def test_real_http
    WebMock.enable_net_connect!
    assert_equal(
      "baza.rb #{BazaRb::VERSION}",
      with_http(200, 'yes') { |baza| baza.name_exists?('simple') }['user-agent']
    )
  end

  def test_push_with_meta
    WebMock.enable_net_connect!
    assert_equal(
      'Ym9vbSE= 0YXQtdC5IQ==',
      with_http(200, 'yes') do |baza|
        baza.push('simple', 'hello, world!', ['boom!', 'хей!'])
      end['x-zerocracy-meta']
    )
  end

  def test_push_with_big_meta
    WebMock.enable_net_connect!
    assert(
      with_http(200, 'yes') do |baza|
        baza.push(
          'simple',
          'hello, world!',
          [
            'pages_url:https://zerocracy.github.io/zerocracy.html',
            'others:https://zerocracy.github.io/zerocracy.html',
            'duration:59595'
          ]
        )
      end['x-zerocracy-meta']
    )
  end

  def test_push_rejects_non_array_meta
    assert_includes(
      assert_raises(RuntimeError) do
        fake_baza.push('simple', 'hello, world!', 'boom!')
      end.message,
      'The "meta" of the job must be an Array'
    )
  end

  def test_push_rejects_invalid_chunk_sizes
    WebMock.disable_net_connect!
    stub_request(:put, 'https://example.org/push/simple').to_return(status: 200)
    [0, -1, 1.5, nil, '1'].each do |size|
      assert_includes(
        assert_raises(RuntimeError) do
          fake_baza.push('simple', 'payload', [], chunk_size: size)
        end.message,
        'The "chunk_size" must be a positive Integer'
      )
    end
    assert_not_requested(:put, 'https://example.org/push/simple')
  end

  def test_durable_save_rejects_invalid_chunk_sizes
    WebMock.disable_net_connect!
    stub_request(:put, 'https://example.org/durables/42').to_return(status: 200)
    Tempfile.create do |file|
      File.binwrite(file.path, 'payload')
      [0, -1, 1.5, nil, '1'].each do |size|
        assert_includes(
          assert_raises(RuntimeError) do
            fake_baza.durable_save(42, file.path, chunk_size: size)
          end.message,
          'The "chunk_size" must be a positive Integer'
        )
      end
    end
    assert_not_requested(:put, 'https://example.org/durables/42')
  end

  def test_push_compressed_content
    WebMock.enable_net_connect!
    fb = Factbase.new
    fb.insert.foo = 'test-' * 10_000
    req =
      with_http(200, 'yes') do |baza|
        baza.push('simple', fb.export, %w[meta1 meta2 meta3])
      end
    assert_equal('application/octet-stream', req.content_type)
    assert_equal('gzip', req['content-encoding'])
    assert_equal(fb.export, Zlib::GzipReader.zcat(StringIO.new(req.body)))
  end

  def test_push_compression_disabled
    WebMock.enable_net_connect!
    fb = Factbase.new
    fb.insert.foo = 'test-' * 10_000
    req =
      with_http(200, 'yes', compress: false) do |baza|
        baza.push('simple', fb.export, %w[meta1 meta2 meta3])
      end
    assert_equal('application/octet-stream', req.content_type)
    assert_equal(fb.export, req.body)
  end

  def test_push_compressed_headers_are_correct
    WebMock.disable_net_connect!
    stub_request(:put, 'https://example.org:443/push/test-pname')
      .with(
        headers: {
          'Content-Type' => 'application/octet-stream',
          'Content-Encoding' => 'gzip'
        }
      )
      .to_return(status: 200, body: '')
    BazaRb.new('example.org', 443, '000', loog: Loog::NULL, compress: true, timeout: 0.1, retries: 2).push(
      'test-pname', 'some data', ['meta']
    )
    assert_requested(:put, 'https://example.org:443/push/test-pname', times: 1)
  end

  def test_enter_raises_when_pname_is_nil
    assert_equal('The "pname" is nil', assert_raises(RuntimeError) { fake_baza.enter(nil, 'b', 'why', nil) }.message)
  end

  def test_enter_raises_when_pname_is_empty
    assert_equal(
      'The "pname" may not be empty',
      assert_raises(RuntimeError) { fake_baza.enter('', 'b', 'why', nil) }.message
    )
  end

  def test_enter_raises_when_badge_is_nil
    assert_equal(
      'The "badge" is nil',
      assert_raises(RuntimeError) { fake_baza.enter('pname', nil, 'why', nil) }.message
    )
  end

  def test_enter_raises_when_badge_is_empty
    assert_equal(
      'The "badge" may not be empty',
      assert_raises(RuntimeError) { fake_baza.enter('pname', '', 'why', nil) }.message
    )
  end

  def test_enter_raises_when_why_is_nil
    assert_equal('The "why" is nil', assert_raises(RuntimeError) { fake_baza.enter('pname', 'b', nil, nil) }.message)
  end

  def test_enter_raises_when_why_is_empty
    assert_equal(
      'The "why" may not be empty',
      assert_raises(RuntimeError) { fake_baza.enter('pname', 'b', '', nil) }.message
    )
  end

  def test_enter_raises_when_job_is_not_integer
    assert_equal(
      'The "job" must be an Integer',
      assert_raises(RuntimeError) { fake_baza.enter('pname', 'b', 'why', '1') }.message
    )
  end

  def test_enter_raises_when_job_is_not_positive
    assert_equal(
      'The "job" must be positive',
      assert_raises(RuntimeError) { fake_baza.enter('pname', 'b', 'why', 0) }.message
    )
  end

  def test_push_meta_uses_strict_encoding
    WebMock.disable_net_connect!
    long = 'a' * 100
    stub_request(:put, 'https://example.org:443/push/test-pname')
      .with(headers: { 'X-Zerocracy-Meta' => Base64.strict_encode64(long) })
      .to_return(status: 200, body: '')
    BazaRb.new('example.org', 443, '000', loog: Loog::NULL, compress: false, timeout: 0.1, retries: 2).push(
      'test-pname', 'some data', [long]
    )
    assert_requested(:put, 'https://example.org:443/push/test-pname', times: 1)
  end

  def test_with_very_short_timeout
    WebMock.enable_net_connect!
    host = '127.0.0.1'
    RandomPort::Pool::SINGLETON.acquire do |port|
      server = TCPServer.new(host, port)
      t =
        Thread.new do
          socket = server.accept
          req = WEBrick::HTTPRequest.new(WEBrick::Config::HTTP)
          req.parse(socket)
          req.body
          sleep(0.1)
          socket.puts("HTTP/1.1 200 OK\r\nContent-Length: 3\r\n\r\nabc")
          socket.close
        end
      assert_includes(
        assert_raises(StandardError) do
          BazaRb.new(host, port, '0000', ssl: false, timeout: 0.01).push('x', 'y', [])
        end.message, 'timed out in'
      )
      t.terminate
      assert(t.join(1))
    end
  end

  def test_durable_load_in_chunks
    WebMock.disable_net_connect!
    Dir.mktmpdir do |dir|
      file = File.join(dir, 'loaded.txt')
      stub_request(:get, 'https://example.org:443/durables/42')
        .with(headers: { 'Range' => 'bytes=0-' })
        .to_return(status: 206, body: '', headers: { 'Content-Range' => 'bytes 0-0/*' })
      stub_request(:get, 'https://example.org:443/durables/42')
        .with(headers: { 'Range' => 'bytes=0-' })
        .to_return(status: 206, body: 'привет', headers: { 'Content-Range' => 'bytes 0-11/25' })
      stub_request(:get, 'https://example.org:443/durables/42')
        .with(headers: { 'Range' => 'bytes=12-' })
        .to_return(status: 206, body: " друг \xFF\xFE\x12", headers: { 'Content-Range' => 'bytes 12-24/25' })
      fake_baza.durable_load(42, file)
      assert_equal("привет друг \xFF\xFE\x12", File.read(file))
    end
  end

  def test_durable_load_rejects_range_without_hyphen
    WebMock.disable_net_connect!
    Dir.mktmpdir do |dir|
      file = File.join(dir, 'loaded.txt')
      stub_request(:get, 'https://example.org:443/durables/42')
        .with(headers: { 'Range' => 'bytes=0-' })
        .to_return(status: 206, body: 'x', headers: { 'Content-Range' => 'bytes 0/10' })
      assert_includes(
        assert_raises(RuntimeError) do
          fake_baza.durable_load(42, file)
        end.message, 'Range is not valid ("0")'
      )
    end
  end

  def test_durable_load_rejects_missing_content_range
    WebMock.disable_net_connect!
    Dir.mktmpdir do |dir|
      file = File.join(dir, 'loaded.txt')
      stub_request(:get, 'https://example.org:443/durables/42')
        .with(headers: { 'Range' => 'bytes=0-' })
        .to_return(status: 206, body: 'x')
      assert_includes(
        assert_raises(RuntimeError) do
          fake_baza.durable_load(42, file)
        end.message, 'Content-Range header is missing'
      )
    end
  end

  def test_durable_load_rejects_range_without_total
    WebMock.disable_net_connect!
    Dir.mktmpdir do |dir|
      file = File.join(dir, 'loaded.txt')
      stub_request(:get, 'https://example.org:443/durables/42')
        .with(headers: { 'Range' => 'bytes=0-' })
        .to_return(status: 206, body: 'x', headers: { 'Content-Range' => 'bytes 0-499' })
      assert_includes(
        assert_raises(RuntimeError) do
          fake_baza.durable_load(42, file)
        end.message, 'Content-Range is not valid ("bytes 0-499")'
      )
    end
  end

  def test_durable_load_with_broken_compression
    WebMock.disable_net_connect!
    Dir.mktmpdir do |dir|
      file = File.join(dir, 'loaded.txt')
      stub_request(:get, 'https://example.org:443/durables/42').to_return(
        status: 200, body: 'this is not gzip!', headers: { 'Content-Encoding' => 'gzip' }
      )
      assert_raises(BazaRb::BadCompression) { fake_baza.durable_load(42, file) }
    end
  end

  def test_durable_load_decodes_uppercase_gzip
    with_gzip('GZIP')
  end

  def test_durable_load_decodes_mixed_case_gzip
    with_gzip('GZip')
  end

  def test_durable_load_decodes_lowercase_gzip
    with_gzip('gzip')
  end

  def test_durable_load_without_encoding
    with_plain({})
  end

  def test_durable_load_with_other_encoding
    with_plain('Content-Encoding' => 'br')
  end

  def test_unzip_rejects_compression_bomb
    bomb = StringIO.new
    gz = Zlib::GzipWriter.new(bomb)
    gz.write('x' * (BazaRb::LIMIT_UNCOMPRESSED + 1))
    gz.close
    assert_includes(
      assert_raises(BazaRb::BadCompression) { fake_baza.__send__(:unzip, bomb.string) }.message,
      'exceeds limit'
    )
  end

  def test_unzip_damaged_deflate_block
    io = StringIO.new
    gz = Zlib::GzipWriter.new(io)
    gz.write('test data to compress' * 10)
    gz.close
    broken = io.string.dup
    broken.setbyte(10, 0xff)
    err = assert_raises(BazaRb::BadCompression) { fake_baza.__send__(:unzip, broken) }
    assert_includes(err.message, 'Failed to unzip')
    assert_instance_of(Zlib::DataError, err.cause)
  end

  def test_unzip_corrupted_deflate_stream
    io = StringIO.new
    gz = Zlib::GzipWriter.new(io)
    gz.write('another payload of text for compression testing' * 20)
    gz.close
    broken = io.string.dup
    broken.setbyte(15, 0xff)
    err = assert_raises(BazaRb::BadCompression) { fake_baza.__send__(:unzip, broken) }
    assert_includes(err.message, 'Failed to unzip')
    assert_instance_of(Zlib::DataError, err.cause)
  end

  def test_unzip_invalid_gzip_header
    err = assert_raises(BazaRb::BadCompression) { fake_baza.__send__(:unzip, 'not a gzip file at all') }
    assert_includes(err.message, 'Failed to unzip')
    assert_kind_of(Zlib::GzipFile::Error, err.cause)
  end

  def test_push_sends_a_gzip_stream_for_each_chunk
    WebMock.disable_net_connect!
    endpoint = 'https://example.org:443/push/chunks'
    chunks = []
    stub_request(:put, endpoint).to_return do |request|
      chunks << [request.headers.dup, request.body.dup]
      { status: 200, body: 'OK' }
    end
    first = ('x' * 64).b
    last = "\x00\xFF".b
    data = first + last
    fake_baza.push('chunks', data, ['build'], chunk_size: first.bytesize)
    assert_requested(:put, endpoint, times: 3)
    assert_equal(%w[0 1 2], chunks.map { |headers, _| headers['X-Zerocracy-Chunk'] })
    decoded = chunks.map { |headers, body| decode(headers, body) }
    assert_equal(first, decoded.first)
    assert_equal(last, decoded[1])
    assert_empty(decoded.last)
    assert_equal(data, decoded.join)
    assert_operator(chunks.first.last.bytesize, :<, decoded.first.bytesize)
    assert_operator(chunks[1].last.bytesize, :>, decoded[1].bytesize)
  end

  def test_unzip_valid_gzip_roundtrip
    original = 'hello world, this is a test string for compression'
    io = StringIO.new
    gz = Zlib::GzipWriter.new(io)
    gz.write(original)
    gz.close
    assert_equal(original, fake_baza.__send__(:unzip, io.string))
  end

  def test_checked_with_internal_error
    WebMock.disable_net_connect!
    stub_request(:get, 'https://example.org:443/test')
      .with(headers: { 'X-Zerocracy-Token' => '000' })
      .to_return(status: 500, headers: { 'X-Zerocracy-Failure' => 'Boom-500', 'X-Zerocracy-FailureMark' => 'mark-500' })
    error =
      assert_raises(BazaRb::ServerFailure) do
        fake_baza.__send__(
          :checked,
          Typhoeus.get('https://example.org:443/test', headers: { 'X-Zerocracy-Token' => '000' })
        )
      end
    assert_includes(error.message, 'Invalid response code #500')
    assert_includes(error.message, "most probably it's an internal error on the server")
    assert_includes(error.message, 'Boom-500')
    assert_includes(error.message, 'mark-500')
  end

  def test_checked_with_unavailable
    WebMock.disable_net_connect!
    stub_request(:get, 'https://example.org:443/test')
      .with(headers: { 'X-Zerocracy-Token' => '000' })
      .to_return(
        status: 503,
        headers: {
          'X-Zerocracy-Failure' => 'Service unavailable',
          'X-Zerocracy-FailureMark' => 'mark-503'
        }
      )
    error =
      assert_raises(BazaRb::ServerFailure) do
        fake_baza.__send__(
          :checked,
          Typhoeus.get('https://example.org:443/test', headers: { 'X-Zerocracy-Token' => '000' })
        )
      end
    assert_includes(error.message, 'Invalid response code #503')
    assert_includes(error.message, "most probably it's an internal error on the server")
    assert_includes(error.message, 'Service unavailable')
    assert_includes(error.message, 'mark-503')
  end

  def test_checked_with_not_found
    WebMock.disable_net_connect!
    stub_request(:get, 'https://example.org:443/test')
      .with(headers: { 'X-Zerocracy-Token' => '000' })
      .to_return(status: 404)
    error =
      assert_raises(BazaRb::ServerFailure) do
        fake_baza.__send__(
          :checked,
          Typhoeus.get('https://example.org:443/test', headers: { 'X-Zerocracy-Token' => '000' })
        )
      end
    assert_includes(error.message, 'Invalid response code #404')
    assert_includes(error.message, 'most probably you are trying to reach a wrong server')
  end

  def test_checked_with_zero_code
    WebMock.disable_net_connect!
    stub_request(:get, 'https://example.org:443/test')
      .with(headers: { 'X-Zerocracy-Token' => '000' })
      .to_return(status: 0)
    error =
      assert_raises(BazaRb::ConnectionFailed) do
        fake_baza.__send__(
          :checked,
          Typhoeus.get('https://example.org:443/test', headers: { 'X-Zerocracy-Token' => '000' })
        )
      end
    assert_kind_of(BazaRb::TimedOut, error, 'ConnectionFailed must inherit from TimedOut so attempt retries it')
    assert_includes(error.message, 'Invalid response code #0')
    assert_includes(error.message, 'most likely a connection failure')
  end

  def test_push_without_compression
    WebMock.disable_net_connect!
    stub_request(:put, 'https://example.org:443/push/test')
      .with(
        headers: {
          'X-Zerocracy-Token' => '000',
          'Content-Type' => 'application/octet-stream',
          'Content-Length' => '4'
        },
        body: 'data'
      )
      .to_return(status: 200, body: '123')
    BazaRb.new('example.org', 443, '000', loog: Loog::NULL, compress: false).push('test', 'data', [])
  end

  def test_download_retries_on_busy_server
    WebMock.disable_net_connect!
    Dir.mktmpdir do |dir|
      file = File.join(dir, 'download.txt')
      attempts = 0
      stub_request(:get, 'https://example.org:443/file')
        .with(headers: { 'Range' => 'bytes=0-' })
        .to_return do |_request|
          attempts += 1
          if attempts < 2
            { status: 429, body: 'Too Many Requests', headers: {} }
          else
            { status: 200, body: 'success content', headers: {} }
          end
        end
      baza = BazaRb.new('example.org', 443, '000', loog: Loog::NULL, compress: false, timeout: 0.1, pause: 0)
      baza.__send__(:download, baza.__send__(:home).append('file'), file)
      assert_equal(2, attempts, 'Expected two HTTP calls due to 429 retries')
      assert_equal('success content', File.read(file))
    end
  end

  def test_download_uses_valid_accept_header
    WebMock.disable_net_connect!
    Dir.mktmpdir do |dir|
      file = File.join(dir, 'download.txt')
      stub_request(:get, 'https://example.org:443/file')
        .with(headers: { 'Accept' => '*/*', 'Range' => 'bytes=0-' })
        .to_return(status: 200, body: 'content', headers: {})
      baza = BazaRb.new('example.org', 443, '000', loog: Loog::NULL, compress: false, timeout: 0.1, pause: 0)
      baza.__send__(:download, baza.__send__(:home).append('file'), file)
      assert_equal('content', File.read(file))
    end
  end

  # A 302 with no body means "come back later", not "the file is empty":
  # download() must skip it instead of treating the empty slice as content.
  def test_download_skips_blank_response
    WebMock.disable_net_connect!
    Dir.mktmpdir do |dir|
      file = File.join(dir, 'download.txt')
      attempts = 0
      stub_request(:get, 'https://example.org:443/file')
        .with(headers: { 'Range' => 'bytes=0-' })
        .to_return do |_request|
          attempts += 1
          if attempts < 2
            { status: 302, body: '', headers: { 'Location' => 'https://example.org:443/elsewhere' } }
          else
            { status: 200, body: 'content', headers: {} }
          end
        end
      baza = BazaRb.new('example.org', 443, '000', loog: Loog::NULL, compress: false, timeout: 0.1, pause: 0)
      baza.__send__(:download, baza.__send__(:home).append('file'), file)
      assert_equal(2, attempts, 'the blank response must be skipped, not retried as a failure')
      assert_equal('content', File.read(file), 'the skipped response must not leave an empty file')
    end
  end

  # Reproduces zerocracy/baza.rb#289: BazaRb#download never retries on
  # timeout because checked() is called outside attempt. After the fix,
  # a libcurl operation_timedout on the first GET re-raises BazaRb::TimedOut
  # from inside attempt, which retries up to @retries times.
  def test_download_retries_on_timeout
    WebMock.disable_net_connect!
    Dir.mktmpdir do |dir|
      file = File.join(dir, 'download.txt')
      stub_request(:get, 'https://example.org:443/file')
        .with(headers: { 'Range' => 'bytes=0-' })
        .to_timeout.then
        .to_return(status: 200, body: 'success content', headers: {})
      baza = BazaRb.new(
        'example.org', 443, '000',
        loog: Loog::NULL, compress: false, timeout: 0.1, retries: 2, pause: 0
      )
      baza.__send__(:download, baza.__send__(:home).append('file'), file)
      assert_equal('success content', File.read(file))
      assert_requested(:get, 'https://example.org:443/file', times: 2)
    end
  end

  def test_enter_uses_empty_cached_result
    WebMock.disable_net_connect!
    lookup = 'https://example.org/result?badge=empty-result'
    stub_request(:get, lookup).to_return(status: 200, body: '')
    assert_equal('', fake_baza.enter('simple', 'empty-result', 'already processed', nil) { flunk('cache miss') })
    assert_requested(:get, lookup, times: 1)
    assert_not_requested(:post, 'https://example.org/valves')
  end

  # Reproduces zerocracy/baza.rb#303: BazaRb#enter wrapped the GET cache check,
  # the user block, and the POST in a single retry region. When the POST timed
  # out, the outer retry re-entered the whole block and ran the user's yield
  # again. The block must execute exactly once per enter() call, even when the
  # POST fails transiently.
  def test_enter_yields_once_on_post_timeout
    WebMock.disable_net_connect!
    stub_request(:get, %r{https://example\.org:443/result}).to_return(status: 204, body: '')
    stub_request(:get, 'https://example.org:443/csrf').to_return(body: 'token')
    stub_request(:post, %r{https://example\.org:443/valves}).to_timeout
    yields = 0
    baza = BazaRb.new('example.org', 443, '000', loog: Loog::NULL, compress: false, timeout: 0.1, retries: 3, pause: 0)
    assert_raises(BazaRb::TimedOut) do
      baza.enter('simple', 'bar', 'no reason', 42) do
        yields += 1
        'result'
      end
    end
    assert_equal(1, yields, 'the user block must be invoked exactly once')
  end

  def test_download_rejects_malformed_total_size
    WebMock.disable_net_connect!
    Dir.mktmpdir do |dir|
      file = File.join(dir, 'download.txt')
      stub_request(:get, 'https://example.org:443/file')
        .with(headers: { 'Range' => 'bytes=0-' })
        .to_return(status: 206, body: 'x', headers: { 'Content-Range' => 'bytes 0-0/*malformed' })
      assert_includes(
        assert_raises(RuntimeError) do
          fake_baza.__send__(:download, fake_baza.__send__(:home).append('file'), file)
        end.message,
        'Total size is not valid ("*malformed")'
      )
    end
  end

  def test_download_rejects_range_end_with_newline
    WebMock.disable_net_connect!
    Dir.mktmpdir do |dir|
      file = File.join(dir, 'download.txt')
      stub_request(:get, 'https://example.org:443/file')
        .with(headers: { 'Range' => 'bytes=0-' })
        .to_return(status: 206, body: 'x', headers: { 'Content-Range' => "bytes 0-12\nfoo/100" })
      assert_includes(
        assert_raises(RuntimeError) do
          fake_baza.__send__(:download, fake_baza.__send__(:home).append('file'), file)
        end.message,
        'Range is not valid'
      )
    end
  end

  def test_upload_retries_on_busy_server
    WebMock.disable_net_connect!
    Dir.mktmpdir do |dir|
      file = File.join(dir, 'upload.txt')
      File.write(file, 'test content')
      attempts = 0
      stub_request(:put, 'https://example.org:443/file')
        .to_return do |_request|
          attempts += 1
          if attempts < 2
            { status: 429, body: 'Too Many Requests' }
          else
            { status: 200, body: 'OK' }
          end
        end
      baza = BazaRb.new('example.org', 443, '000', loog: Loog::NULL, compress: false, timeout: 0.1, pause: 0)
      baza.__send__(:upload, baza.__send__(:home).append('file'), file)
      assert_equal(2, attempts, 'Expected 2 HTTP calls due to 429 retries')
    end
  end

  def test_post_retries_on_busy_server
    WebMock.disable_net_connect!
    stub_request(:get, 'https://example.org:443/csrf').to_return(body: 'token')
    attempts = 0
    stub_request(:post, 'https://example.org:443/lock/simple')
      .to_return do |_request|
        attempts += 1
        if attempts < 2
          { status: 429, body: 'Too Many Requests' }
        else
          { status: 302, body: '' }
        end
      end
    BazaRb.new('example.org', 443, '000', loog: Loog::NULL, compress: false, timeout: 0.1, pause: 0).lock(
      'simple',
      'owner'
    )
    assert_equal(2, attempts, 'Expected 2 HTTP calls due to 429 retries on POST')
  end

  # Reproduces zerocracy/baza.rb#122: when an upstream proxy aborts an in-flight
  # request (e.g. nginx returns 499 "Client Closed Request" after a load-balancer
  # timeout), the failure is server-side from the client's point of view and
  # should be retried, just like 5xx responses.
  def test_upload_retries_on_client_close
    WebMock.disable_net_connect!
    Dir.mktmpdir do |dir|
      file = File.join(dir, 'upload.txt')
      File.write(file, 'test content')
      attempts = 0
      stub_request(:put, 'https://example.org:443/file')
        .to_return do |_request|
          attempts += 1
          if attempts < 2
            { status: 499, body: 'Client Closed Request' }
          else
            { status: 200, body: 'OK' }
          end
        end
      baza = BazaRb.new('example.org', 443, '000', loog: Loog::NULL, compress: false, timeout: 0.1, pause: 0)
      baza.__send__(:upload, baza.__send__(:home).append('file'), file)
      assert_equal(2, attempts, 'Expected 2 HTTP calls due to 499 retries')
    end
  end

  # Reproduces zerocracy/baza.rb#111: when libcurl reports a transport-level
  # failure such as CURLE_PARTIAL_FILE (HTTP code 0, Typhoeus return_code
  # :partial_file), BazaRb#checked must raise something that BazaRb#attempt
  # will retry, so an upload doesn't abort the whole pipeline on the first
  # transient failure.
  def test_checked_partial_file_is_retryable
    WebMock.disable_net_connect!
    fake = Typhoeus::Response.new(
      return_code: :partial_file,
      return_message: 'Transferred a partial file',
      code: 0,
      total_time: 0.01
    )
    fake.request = Typhoeus::Request.new('https://example.org:443/file', method: :put)
    error = assert_raises(BazaRb::ConnectionFailed) { fake_baza.__send__(:checked, fake) }
    assert_kind_of(BazaRb::TimedOut, error, 'must inherit from TimedOut so attempt retries it')
    assert_includes(error.message, 'r:partial_file')
    attempts = 0
    fast = BazaRb.new('example.org', 443, '000', loog: Loog::NULL, retries: 2, pause: 0)
    assert_equal(
      'simulated partial file',
      assert_raises(BazaRb::ConnectionFailed) do
        fast.__send__(:attempt) do
          attempts += 1
          raise(BazaRb::ConnectionFailed, 'simulated partial file')
        end
      end.message
    )
    assert_operator(attempts, :>, 1, 'attempt must retry on ConnectionFailed (it is a TimedOut)')
  end

  def test_durable_load_from_sinatra
    WebMock.enable_net_connect!
    Dir.mktmpdir do |dir|
      with_sinatra do |baza|
        file = File.join(dir, 'x.txt')
        baza.durable_load(42, file)
        assert_equal("Hello, \xFF\xFE\x12!", File.read(file))
      end
    end
  end

  def test_download_sticks_host
    WebMock.disable_net_connect!
    Dir.mktmpdir do |dir|
      file = File.join(dir, 'test.txt')
      host = 'example.org'
      other = 'server2.example.org'
      baza = BazaRb.new(host, 443, '000', loog: Loog::NULL, compress: false)
      stub_request(:get, "https://#{host}:443/file")
        .with(headers: { 'Range' => 'bytes=0-' })
        .to_return(
          status: 200,
          body: 'file content',
          headers: { 'X-Zerocracy-Host' => other }
        )
      baza.__send__(:download, baza.__send__(:home).append('file'), file)
      assert_equal('file content', File.read(file), 'File should be downloaded correctly')
      second = File.join(dir, 'test2.txt')
      stub_request(:get, "https://#{other}:443/second")
        .with(headers: { 'Range' => 'bytes=0-' })
        .to_return(
          status: 200,
          body: 'second file',
          headers: {}
        )
      baza.__send__(:download, baza.__send__(:home).append('second'), second)
      assert_equal('second file', File.read(second), 'Second request should go to new host')
    end
  end

  def test_download_switches_host_mid_range
    WebMock.disable_net_connect!
    Dir.mktmpdir do |dir|
      file = File.join(dir, 'chunked.txt')
      host = 'example.org'
      other = 'server2.example.org'
      baza = BazaRb.new(host, 443, '000', loog: Loog::NULL, compress: false)
      stub_request(:get, "https://#{host}:443/file")
        .with(headers: { 'Range' => 'bytes=0-' })
        .to_return(
          status: 206,
          body: 'first ',
          headers: {
            'X-Zerocracy-Host' => other,
            'Content-Range' => 'bytes 0-5/11'
          }
        )
      stub_request(:get, "https://#{other}:443/file")
        .with(headers: { 'Range' => 'bytes=6-' })
        .to_return(
          status: 206,
          body: 'chunk',
          headers: { 'Content-Range' => 'bytes 6-10/11' }
        )
      baza.__send__(:download, baza.__send__(:home).append('file'), file)
      assert_equal('first chunk', File.read(file), 'All chunks should be downloaded')
    end
  end

  def test_upload_sticks_host
    WebMock.disable_net_connect!
    Dir.mktmpdir do |dir|
      file = File.join(dir, 'upload.txt')
      File.write(file, 'test data')
      host = 'example.org'
      other = 'server2.example.org'
      baza = BazaRb.new(host, 443, '000', loog: Loog::NULL, compress: false)
      stub_request(:put, "https://#{host}:443/file")
        .to_return(
          status: 200,
          body: 'OK',
          headers: { 'X-Zerocracy-Host' => other }
        )
      baza.__send__(:upload, baza.__send__(:home).append('file'), file)
      stub_request(:put, "https://#{other}:443/second").to_return(status: 200, body: 'OK')
      baza.__send__(:upload, baza.__send__(:home).append('second'), file)
    end
  end

  def test_rehost_is_thread_safe
    baza = BazaRb.new('example.org', 443, '000', loog: Loog::NULL, compress: false)
    candidates = (1..16).map { |i| "server#{i}.example.org" }
    barrier = Queue.new
    candidates.map do |name|
      Thread.new do
        barrier.pop
        ret = Struct.new(:headers).new({ 'X-Zerocracy-Host' => name })
        50.times { baza.__send__(:rehost, ret, baza.__send__(:home)) }
      end
    end.tap do |ts|
      candidates.size.times { barrier << :go }
      ts.each(&:join)
    end
    assert_includes(
      candidates,
      baza.instance_variable_get(:@host),
      'rehost should leave @host at one of the candidate hostnames'
    )
  end

  def test_lock_raises_when_owner_is_empty
    assert_equal(
      'The "owner" of the lock may not be empty',
      assert_raises(RuntimeError) { fake_baza.lock('pname', '') }.message
    )
  end

  def test_lock_raises_when_pname_is_invalid
    assert_includes(assert_raises(RuntimeError) { fake_baza.lock('INVALID', 'owner') }.message, 'is not valid')
  end

  def test_lock_raises_when_pname_is_too_long
    assert_includes(assert_raises(RuntimeError) { fake_baza.lock('a' * 33, 'owner') }.message, 'is too long')
  end

  def test_unlock_raises_when_pname_is_invalid
    assert_includes(assert_raises(RuntimeError) { fake_baza.unlock('BAD!', 'owner') }.message, 'is not valid')
  end

  def test_name_exists_raises_when_pname_is_invalid
    assert_includes(assert_raises(RuntimeError) { fake_baza.name_exists?('with space') }.message, 'is not valid')
  end

  def test_recent_raises_when_pname_is_invalid
    assert_includes(assert_raises(RuntimeError) { fake_baza.recent('../etc') }.message, 'is not valid')
  end

  def test_push_raises_when_data_is_empty
    assert_equal(
      'The "data" of the job may not be empty',
      assert_raises(RuntimeError) { fake_baza.push('pname', '', []) }.message
    )
  end

  def test_push_raises_when_pname_is_invalid
    assert_includes(assert_raises(RuntimeError) { fake_baza.push('INVALID', 'data', []) }.message, 'is not valid')
  end

  def test_push_raises_when_pname_is_too_long
    assert_includes(assert_raises(RuntimeError) { fake_baza.push('a' * 33, 'data', []) }.message, 'is too long')
  end

  def test_push_removes_temporary_file
    baza = BazaRb.new('example.org', 443, '000', loog: Loog::NULL, compress: false)
    baza.define_singleton_method(:upload) do |_uri, path, _headers, **_kwargs|
      @seen = path
      true
    end
    baza.push('myproduct', 'sample-factbase-data', [])
    seen = baza.instance_variable_get(:@seen)
    refute_nil(seen, 'Temporary file path was yielded to upload')
    refute_path_exists(seen, 'Temporary file used during push should be unlinked after return')
  end

  def test_pull_removes_temporary_file
    baza = BazaRb.new('example.org', 443, '000', loog: Loog::NULL, compress: false)
    baza.define_singleton_method(:download) do |_uri, path|
      @seen = path
      File.binwrite(path, 'sample-data')
      true
    end
    assert_equal('sample-data', baza.pull(42))
    seen = baza.instance_variable_get(:@seen)
    refute_nil(seen, 'Temporary file path was yielded to download')
    refute_path_exists(seen, 'Temporary file used during pull should be unlinked after return')
  end

  def test_push_removes_temporary_file_on_error
    baza = BazaRb.new('example.org', 443, '000', loog: Loog::NULL, compress: false)
    baza.define_singleton_method(:upload) do |_uri, path, _headers, **_kwargs|
      @seen = path
      raise(StandardError, 'failed')
    end
    assert_raises(StandardError) { baza.push('myproduct', 'sample-factbase-data', []) }
    seen = baza.instance_variable_get(:@seen)
    refute_nil(seen)
    refute_path_exists(seen)
  end

  def test_pull_removes_temporary_file_on_error
    baza = BazaRb.new('example.org', 443, '000', loog: Loog::NULL, compress: false)
    baza.define_singleton_method(:download) do |_uri, path|
      @seen = path
      raise(StandardError, 'failed')
    end
    assert_raises(StandardError) { baza.pull(42) }
    seen = baza.instance_variable_get(:@seen)
    refute_nil(seen)
    refute_path_exists(seen)
  end

  def test_transfer_raises_when_amount_is_not_positive
    [0.0, -1.0, -0.000001].each do |amount|
      assert_equal(
        'The "amount" must be positive',
        assert_raises(RuntimeError) { fake_baza.transfer('jeff', amount, 'pay') }.message
      )
    end
  end

  def test_transfer_raises_when_recipient_is_invalid
    ['', "jeff\nbad", 'jeff@example.com'].each do |recipient|
      assert_equal(
        "The recipient #{recipient.inspect} is not valid",
        assert_raises(RuntimeError) { fake_baza.transfer(recipient, 1.0, 'pay') }.message
      )
    end
  end

  def test_transfer_raises_when_summary_is_empty
    assert_equal(
      'The summary "" is empty',
      assert_raises(RuntimeError) { fake_baza.transfer('jeff', 1.0, '') }.message
    )
  end

  def test_transfer_raises_when_job_is_invalid
    [['1', 'The ID must be an Integer'], [0, 'The ID must be positive']].each do |job, message|
      assert_equal(message, assert_raises(RuntimeError) { fake_baza.transfer('jeff', 1.0, 'pay', job:) }.message)
    end
  end

  def test_fee_raises_when_amount_is_not_positive
    [0.0, -1.0, -0.000001].each do |amount|
      assert_equal(
        'The "amount" must be positive',
        assert_raises(RuntimeError) { fake_baza.fee('unknown', amount, 'pay', 42) }.message
      )
    end
  end

  def test_fee_raises_when_tab_is_empty
    assert_equal(
      'The "tab" may not be empty',
      assert_raises(RuntimeError) { fake_baza.fee('', 1.0, 'pay', 42) }.message
    )
  end

  def test_fee_raises_when_summary_is_empty
    real = assert_raises(RuntimeError) { fake_baza.fee('unknown', 1.0, '', 42) }.message
    assert_equal('The summary "" is empty', real)
    assert_equal(real, assert_raises(RuntimeError) { BazaRb::Fake.new.fee('unknown', 1.0, '', 42) }.message)
  end

  def test_fee_raises_when_summary_is_nil
    real = assert_raises(RuntimeError) { fake_baza.fee('unknown', 1.0, nil, 42) }.message
    assert_equal('The "summary" is nil', real)
    assert_equal(real, assert_raises(RuntimeError) { BazaRb::Fake.new.fee('unknown', 1.0, nil, 42) }.message)
  end

  def test_fee_rejects_empty_summary_before_http
    WebMock.disable_net_connect!
    assert_raises(RuntimeError) { fake_baza.fee('unknown', 1.0, '', 42) }
    assert_not_requested(:post, 'https://example.org/account/fee')
  end

  def test_fee_accepts_whitespace_only_summary
    WebMock.disable_net_connect!
    stub_request(:get, 'https://example.org/csrf').to_return(body: 'token')
    stub_request(:post, 'https://example.org/account/fee').to_return(
      status: 302, headers: { 'X-Zerocracy-ReceiptId' => '7' }
    )
    assert_equal(7, fake_baza(compress: false).fee('unknown', 1.0, ' ', 42))
    assert_equal(42, BazaRb::Fake.new.fee('unknown', 1.0, ' ', 42))
  end

  def test_transfer_works_with_bigdecimal
    WebMock.disable_net_connect!
    stub_request(:get, 'https://example.org/csrf').to_return(body: 'token')
    stub_request(:post, 'https://example.org/account/transfer').to_return(
      status: 302, headers: { 'X-Zerocracy-ReceiptId' => '7' }
    )
    assert_equal(7, fake_baza(compress: false).transfer('jeff', BigDecimal('1.23456789'), 'pay'))
    assert_requested(:post, 'https://example.org/account/transfer') do |req|
      req.body.include?('amount=1.234567')
    end
  end

  def test_transfer_sends_badge
    WebMock.disable_net_connect!
    stub_request(:get, 'https://example.org/csrf').to_return(body: 'token')
    stub_request(:post, 'https://example.org/account/transfer').to_return(
      status: 302, headers: { 'X-Zerocracy-ReceiptId' => '7' }
    )
    assert_equal(7, fake_baza(compress: false).transfer('jeff', 1.0, 'pay', badge: 'pay-reward-99'))
    assert_requested(:post, 'https://example.org/account/transfer') do |req|
      req.body.include?('badge=pay-reward-99')
    end
  end

  def test_transfer_omits_badge_when_nil
    WebMock.disable_net_connect!
    stub_request(:get, 'https://example.org/csrf').to_return(body: 'token')
    stub_request(:post, 'https://example.org/account/transfer').to_return(
      status: 302, headers: { 'X-Zerocracy-ReceiptId' => '7' }
    )
    assert_equal(7, fake_baza(compress: false).transfer('jeff', 1.0, 'pay'))
    assert_requested(:post, 'https://example.org/account/transfer') do |req|
      !req.body.include?('badge=')
    end
  end

  def test_fee_raises_when_job_is_not_positive
    assert_equal(
      'The "job" must be positive',
      assert_raises(RuntimeError) { fake_baza.fee('unknown', 1.0, 'test', -1) }.message
    )
  end

  def test_fee_works_with_bigdecimal
    WebMock.disable_net_connect!
    stub_request(:get, 'https://example.org/csrf').to_return(body: 'token')
    stub_request(:post, 'https://example.org/account/fee').to_return(
      status: 302, headers: { 'X-Zerocracy-ReceiptId' => '7' }
    )
    assert_equal(7, fake_baza(compress: false).fee('unknown', BigDecimal('0.00000123'), 'test-fee', 42))
    assert_requested(:post, 'https://example.org/account/fee') do |req|
      req.body.include?('amount=0.000001')
    end
  end

  def test_pull_raises_when_id_is_not_integer
    assert_equal('The ID of the job must be an Integer', assert_raises(RuntimeError) { fake_baza.pull(42.5) }.message)
  end

  def test_finished_raises_when_id_is_not_integer
    assert_equal(
      'The ID of the job must be an Integer',
      assert_raises(RuntimeError) { fake_baza.finished?(42.5) }.message
    )
  end

  def test_stdout_raises_when_id_is_not_integer
    assert_equal(
      'The ID of the job must be an Integer',
      assert_raises(RuntimeError) { fake_baza.stdout(42.5) }.message
    )
  end

  def test_exit_code_raises_when_id_is_not_integer
    assert_equal(
      'The ID of the job must be an Integer',
      assert_raises(RuntimeError) { fake_baza.exit_code(42.5) }.message
    )
  end

  def test_verified_raises_when_id_is_not_integer
    assert_equal(
      'The ID of the job must be an Integer',
      assert_raises(RuntimeError) { fake_baza.verified(42.5) }.message
    )
  end

  def test_roundtrips_compressed_chunks
    WebMock.disable_net_connect!
    chunks = []
    stub_request(:put, 'https://example.org/durables/42').to_return do |request|
      chunks << [
        request.headers.fetch('X-Zerocracy-Chunk'),
        request.headers['Content-Encoding'],
        request.headers.fetch('Content-Length'),
        request.body
      ]
      { status: 200 }
    end
    payload = "A\x00B\xFF\x80C\x01".b
    Dir.mktmpdir do |dir|
      path = File.join(dir, 'archive.bin')
      File.binwrite(path, payload)
      fake_baza(compress: true).durable_save(42, path, chunk_size: 3)
    end
    assert_equal(%w[0 1 2 3], chunks.map(&:first))
    parts =
      chunks.map do |number, coding, length, body|
        assert_equal('gzip', coding, "Encoding of chunk #{number}")
        assert_equal(body.bytesize.to_s, length, "Wire length of chunk #{number}")
        Zlib.gunzip(body)
      end
    assert_equal([3, 3, 1, 0], parts.map(&:bytesize))
    assert_empty(parts.last)
    assert_equal(payload, parts.join)
  end

  def test_upload_switches_host_mid_chunks
    WebMock.disable_net_connect!
    Dir.mktmpdir do |dir|
      file = File.join(dir, 'large.txt')
      File.write(file, 'x' * 2_000_000)
      host = 'example.org'
      other = 'server2.example.org'
      baza = BazaRb.new(host, 443, '000', loog: Loog::NULL, compress: false)
      stub_request(:put, "https://#{host}:443/file")
        .with(headers: { 'X-Zerocracy-Chunk' => '0' })
        .to_return(
          status: 200,
          body: 'OK',
          headers: { 'X-Zerocracy-Host' => other }
        )
      stub_request(:put, "https://#{other}:443/file")
        .with(headers: { 'X-Zerocracy-Chunk' => '1' })
        .to_return(
          status: 200,
          body: 'OK',
          headers: {}
        )
      stub_request(:put, "https://#{other}:443/file")
        .with(headers: { 'X-Zerocracy-Chunk' => '2' })
        .to_return(
          status: 200,
          body: 'OK',
          headers: {}
        )
      baza.__send__(:upload, baza.__send__(:home).append('file'), file, {}, chunk_size: 1_000_000)
    end
  end

  # Reproduces zerocracy/baza.rb#109: when the server is rebooted in the
  # middle of a chunked upload, it loses the partial state and on the next
  # PUT replies "400 Bad Request" with an "Expecting chunk #N" hint in the
  # `X-Zerocracy-Flash` header. The client should restart the upload from
  # the chunk the server is asking for, instead of aborting the whole job.
  def test_upload_restarts_when_server_loses_chunk
    WebMock.disable_net_connect!
    Dir.mktmpdir do |dir|
      file = File.join(dir, 'large.txt')
      File.write(file, 'x' * 2_000_000)
      received = []
      rebooted = false
      stub_request(:put, 'https://example.org:443/file')
        .to_return do |request|
          chunk = request.headers['X-Zerocracy-Chunk']
          received << chunk
          if chunk == '1' && !rebooted
            rebooted = true
            {
              status: 400,
              headers: {
                'X-Zerocracy-Flash' => 'Expecting chunk #0 (0b are here), received #1'
              }
            }
          else
            { status: 200, body: 'OK' }
          end
        end
      baza = BazaRb.new('example.org', 443, '000', loog: Loog::NULL, compress: false, retries: 2, pause: 0)
      baza.__send__(:upload, baza.__send__(:home).append('file'), file, {}, chunk_size: 1_000_000)
      assert_equal(
        %w[0 1 0 1 2], received,
        'Expected the client to restart the upload from chunk #0 after the reboot, ' \
        'then re-send chunks 0 and 1 plus the empty terminating chunk #2'
      )
    end
  end

  # Covers the `raise if match.nil?` exit of the upload rescue block: when the
  # server replies "400 Bad Request" with a flash that does not match the
  # `Expecting chunk #N` hint (for example a generic `Server out of disk`),
  # `BazaRb#upload` must re-raise the original `BazaRb::ServerFailure` on the
  # first PUT instead of entering the rewind loop.
  def test_upload_raises_on_unmatched_flash
    WebMock.disable_net_connect!
    Dir.mktmpdir do |dir|
      file = File.join(dir, 'large.txt')
      File.write(file, 'x' * 2_000_000)
      received = []
      stub_request(:put, 'https://example.org:443/file')
        .to_return do |request|
          received << request.headers['X-Zerocracy-Chunk']
          {
            status: 400,
            headers: { 'X-Zerocracy-Flash' => 'Server out of disk' }
          }
        end
      baza = BazaRb.new('example.org', 443, '000', loog: Loog::NULL, compress: false, retries: 2, pause: 0)
      assert_match(
        /Server out of disk/,
        assert_raises(BazaRb::ServerFailure) do
          baza.__send__(:upload, baza.__send__(:home).append('file'), file, {}, chunk_size: 1_000_000)
        end.message
      )
      assert_equal(
        %w[0], received,
        'Expected the client to fail on the first PUT without rewinding ' \
        'when the X-Zerocracy-Flash header does not carry an "Expecting chunk #N" hint'
      )
    end
  end

  def test_upload_rejects_hint_that_skips_unsent_data
    WebMock.disable_net_connect!
    received = []
    stub_request(:put, 'https://example.org:443/durables/42').to_return do |request|
      chunk = request.headers.fetch('X-Zerocracy-Chunk')
      received << chunk
      if chunk == '0'
        { status: 400, headers: { 'X-Zerocracy-Flash' => 'Expecting chunk #2, received #0' } }
      else
        { status: 200 }
      end
    end
    Dir.mktmpdir do |dir|
      file = File.join(dir, 'payload')
      File.binwrite(file, 'ABC')
      baza = BazaRb.new('example.org', 443, '000', loog: Loog::NULL, compress: false, retries: 1, pause: 0)
      assert_match(
        /Expecting chunk #2/,
        assert_raises(BazaRb::ServerFailure) { baza.durable_save(42, file, chunk_size: 1) }.message
      )
    end
    assert_equal(['0'], received)
  end

  def test_upload_resumes_the_next_chunk
    WebMock.disable_net_connect!
    received = []
    stub_request(:put, 'https://example.org:443/durables/42').to_return do |request|
      chunk = request.headers.fetch('X-Zerocracy-Chunk')
      received << chunk
      if chunk == '0'
        { status: 400, headers: { 'X-Zerocracy-Flash' => 'Expecting chunk #1, received #0' } }
      else
        { status: 200 }
      end
    end
    Dir.mktmpdir do |dir|
      file = File.join(dir, 'payload')
      File.binwrite(file, 'ABC')
      BazaRb.new('example.org', 443, '000', loog: Loog::NULL, compress: false, retries: 1, pause: 0)
        .durable_save(42, file, chunk_size: 1)
    end
    assert_equal(%w[0 1 2 3], received)
  end

  def test_upload_resumes_past_a_previous_rewind
    WebMock.disable_net_connect!
    received = []
    stub_request(:put, 'https://example.org:443/durables/42').to_return do |request|
      received << request.headers.fetch('X-Zerocracy-Chunk')
      case received.length
      when 3
        { status: 400, headers: { 'X-Zerocracy-Flash' => 'Expecting chunk #0, received #2' } }
      when 4
        { status: 400, headers: { 'X-Zerocracy-Flash' => 'Expecting chunk #2, received #0' } }
      else
        { status: 200 }
      end
    end
    Dir.mktmpdir do |dir|
      file = File.join(dir, 'payload')
      File.binwrite(file, 'ABC')
      BazaRb.new('example.org', 443, '000', loog: Loog::NULL, compress: false, retries: 2, pause: 0)
        .durable_save(42, file, chunk_size: 1)
    end
    assert_equal(%w[0 1 2 0 2 3], received)
  end

  # Covers the out-of-range chunk rewind rejection in BazaRb#upload:
  # when the server responds with a chunk number at or past EOF, the upload
  # must fail with BazaRb::ServerFailure instead of seeking past EOF, sending
  # an empty slice, and falsely reporting success.
  def test_upload_raises_on_out_of_range_chunk_rewind
    WebMock.disable_net_connect!
    Dir.mktmpdir do |dir|
      file = File.join(dir, 'large.txt')
      File.write(file, 'x' * 1_000_001)
      received = []
      stub_request(:put, 'https://example.org:443/file')
        .to_return do |request|
          received << request.headers['X-Zerocracy-Chunk']
          {
            status: 400,
            headers: {
              'X-Zerocracy-Flash' => 'Expecting chunk #99 (0b are here), received #0'
            }
          }
        end
      baza = BazaRb.new('example.org', 443, '000', loog: Loog::NULL, compress: false, retries: 2, pause: 0)
      assert_match(
        /Expecting chunk #99/,
        assert_raises(BazaRb::ServerFailure) do
          baza.__send__(:upload, baza.__send__(:home).append('file'), file, {}, chunk_size: 1_000_000)
        end.message
      )
      assert_equal(%w[0], received, 'Expected the client to fail on out-of-range rewind without empty chunk')
    end
  end

  def test_upload_raises_on_chunk_rewind_at_eof
    WebMock.disable_net_connect!
    Dir.mktmpdir do |dir|
      file = File.join(dir, 'large.txt')
      File.write(file, 'x' * 1_000_001)
      received = []
      stub_request(:put, 'https://example.org:443/file')
        .to_return do |request|
          received << request.headers['X-Zerocracy-Chunk']
          {
            status: 400,
            headers: {
              'X-Zerocracy-Flash' => 'Expecting chunk #2 (0b are here), received #0'
            }
          }
        end
      baza = BazaRb.new('example.org', 443, '000', loog: Loog::NULL, compress: false, retries: 2, pause: 0)
      assert_match(
        /Expecting chunk #2/,
        assert_raises(BazaRb::ServerFailure) do
          baza.__send__(:upload, baza.__send__(:home).append('file'), file, {}, chunk_size: 1_000_000)
        end.message
      )
      assert_equal(%w[0], received, 'Expected the client to fail on EOF chunk rewind')
    end
  end

  # Covers the `raise if rewinds > @retries` exit of the upload rescue block:
  # when the server keeps returning a matching `Expecting chunk #N` flash on
  # every PUT, the rewind loop must terminate after the rewind count exceeds
  # the `retries:` setting and re-raise the original `BazaRb::ServerFailure`,
  # so a stuck server does not spin the client forever.
  def test_upload_raises_when_rewinds_exceed_retries
    WebMock.disable_net_connect!
    Dir.mktmpdir do |dir|
      file = File.join(dir, 'large.txt')
      File.write(file, 'x' * 2_000_000)
      received = []
      stub_request(:put, 'https://example.org:443/file')
        .to_return do |request|
          chunk = request.headers['X-Zerocracy-Chunk']
          received << chunk
          if chunk == '1'
            {
              status: 400,
              headers: {
                'X-Zerocracy-Flash' => 'Expecting chunk #0 (0b are here), received #1'
              }
            }
          else
            { status: 200, body: 'OK' }
          end
        end
      retries = 2
      baza = BazaRb.new('example.org', 443, '000', loog: Loog::NULL, compress: false, retries: retries, pause: 0)
      assert_match(
        /Expecting chunk #0/,
        assert_raises(BazaRb::ServerFailure) do
          baza.__send__(:upload, baza.__send__(:home).append('file'), file, {}, chunk_size: 1_000_000)
        end.message
      )
      assert_equal(
        retries + 1, received.count('1'),
        'Expected the rewind loop to stop after rewinds exceeds the retries: setting'
      )
    end
  end

  def test_enter_yields_once_on_transient_post_failure
    WebMock.disable_net_connect!
    csrf = 'swordfish'
    stub_request(:get, 'https://example.org:443/result?badge=test-badge').to_return(status: 204, body: '')
    stub_request(:get, 'https://example.org:443/csrf').to_return(status: 200, body: csrf)
    stub_request(:post, 'https://example.org:443/valves')
      .with(
        body: {
          '_csrf' => csrf,
          'badge' => 'test-badge',
          'pname' => 'test',
          'result' => 'computed',
          'why' => 'testing'
        }
      )
      .to_timeout.then
      .to_return(status: 302, headers: {})
    baza = BazaRb.new(
      'example.org', 443, '000',
      loog: Loog::NULL, compress: false, timeout: 0.1, retries: 2, pause: 0
    )
    yld = 0
    assert_equal(
      'computed',
      baza.enter('test', 'test-badge', 'testing', nil) do
        yld += 1
        'computed'
      end
    )
    assert_equal(1, yld, 'User block must yield exactly once')
    assert_requested(:post, 'https://example.org:443/valves', times: 2)
  end

  def test_post_csrf_timeout_does_not_multiply_retries
    WebMock.disable_net_connect!
    stub_request(:get, 'https://example.org:443/csrf').to_timeout
    assert_raises(BazaRb::TimedOut) do
      BazaRb.new(
        'example.org', 443, '000',
        loog: Loog::NULL, compress: false, timeout: 0.1, retries: 2, pause: 0
      ).lock('simple', 'owner')
    end
    assert_requested(:get, 'https://example.org:443/csrf', times: 3)
  end

  def test_post_includes_csrf_token_in_body
    WebMock.disable_net_connect!
    stub_request(:get, 'https://example.org:443/csrf').to_return(body: 'token-xyz')
    payload = nil
    stub_request(:post, 'https://example.org:443/lock/simple')
      .to_return do |req|
        payload = req.body
        { status: 302, body: '' }
      end
    BazaRb.new(
      'example.org', 443, '000',
      loog: Loog::NULL, compress: false, timeout: 0.1, retries: 1, pause: 0
    ).lock('simple', 'owner')
    refute_nil(payload)
    assert_includes(payload, '_csrf=token-xyz')
    assert_includes(payload, 'owner=owner')
  end

  def test_rehost_handles_duplicate_host_header
    baza = BazaRb.new('example.org', 443, '000', loog: Loog::NULL, compress: false)
    uri = baza.__send__(
      :rehost,
      Struct.new(:headers).new({ 'X-Zerocracy-Host' => ['s1.example.org', 's2.example.org'] }),
      baza.__send__(:home)
    )
    assert_equal('s2.example.org', URI(uri.to_s).host)
    assert_equal('s2.example.org', baza.instance_variable_get(:@host))
    assert_equal(
      's2.example.org',
      URI(baza.__send__(:rehost, Struct.new(:headers).new({ 'X-Zerocracy-Host' => [] }), uri).to_s).host
    )
  end

  def test_download_handles_duplicate_headers
    WebMock.disable_net_connect!
    buf = StringIO.new
    gz = Zlib::GzipWriter.new(buf)
    gz.write('hello')
    gz.close
    Dir.mktmpdir do |dir|
      file = File.join(dir, 'dup.txt')
      stub_request(:get, 'https://example.org:443/file')
        .with(headers: { 'Range' => 'bytes=0-' })
        .to_return(
          status: 206,
          body: buf.string,
          headers: {
            'Content-Encoding' => %w[gzip gzip],
            'Content-Range' => ['bytes 0-4/5', 'bytes 0-4/5'],
            'Content-Length' => [buf.string.bytesize.to_s, buf.string.bytesize.to_s]
          }
        )
      fake_baza.__send__(:download, fake_baza.__send__(:home).append('file'), file)
      assert_equal('hello', File.read(file))
    end
  end

  def test_crange_handles_array_headers
    assert_equal(%w[0-4 5], fake_baza.__send__(:crange, { 'Content-Range' => ['bytes 0-4/5', 'bytes 0-4/5'] }))
    assert_equal(
      'Content-Range header is missing',
      assert_raises(RuntimeError) { fake_baza.__send__(:crange, { 'Content-Range' => [] }) }.message
    )
  end

  private

  def with_gzip(coding)
    WebMock.disable_net_connect!
    payload = "durable payload\x00\xFF".b
    stream = StringIO.new
    writer = Zlib::GzipWriter.new(stream)
    writer.write(payload)
    writer.close
    stub_request(:get, 'https://example.org:443/durables/517').to_return(
      status: 200,
      body: stream.string,
      headers: { 'Content-Encoding' => coding }
    )
    Dir.mktmpdir do |dir|
      file = File.join(dir, 'loaded.bin')
      fake_baza.durable_load(517, file)
      assert_equal(payload, File.binread(file))
    end
  end

  def with_plain(response_headers)
    WebMock.disable_net_connect!
    payload = "plain durable payload\x00\xFF".b
    stub_request(:get, 'https://example.org:443/durables/518').to_return(
      status: 200, body: payload, headers: response_headers
    )
    Dir.mktmpdir do |dir|
      file = File.join(dir, 'loaded.bin')
      fake_baza.durable_load(518, file)
      assert_equal(payload, File.binread(file))
    end
  end

  def with_sinatra
    Dir.mktmpdir do |dir|
      app = File.join(dir, 'app.rb')
      File.write(
        app,
        "
        require 'rack'
        require 'sinatra'
        use Rack::Deflater
        get '/' do
          'I am alive'
        end
        get '/durables/42' do
          \"Hello, \\xFF\\xFE\\x12!\"
        end
        "
      )
      RandomPort::Pool::SINGLETON.acquire do |port|
        host = '127.0.0.1'
        qbash("bundle exec ruby #{Shellwords.escape(app)} -p #{port}", stdout: Loog::NULL, accept: nil) do
          loop do
            break if Typhoeus::Request.get("http://#{host}:#{port}").code == 200
            sleep(0.1)
          end
          yield(BazaRb.new(host, port, '0000-0000-0000', ssl: false))
        end
      end
    end
  end

  def with_http(code, response, opts = {})
    opts = { ssl: false, timeout: 1 }.merge(opts)
    WebMock.enable_net_connect!
    req = WEBrick::HTTPRequest.new(WEBrick::Config::HTTP)
    host = '127.0.0.1'
    RandomPort::Pool::SINGLETON.acquire do |port|
      server = TCPServer.new(host, port)
      t =
        Thread.new do
          socket = server.accept
          req.parse(socket)
          body = req.body
          len = req.header['content-length'].first.to_i
          if body.nil? || len == body.size
            socket.puts("HTTP/1.1 #{code} OK\r\nContent-Length: #{response.length}\r\n\r\n#{response}")
          else
            socket.puts("HTTP/1.1 400 Bad Request\r\n")
          end
          socket.close
        end
      yield(BazaRb.new(host, port, '0000', **opts))
      t.terminate
      assert(t.join(1))
    end
    req
  end

  def decode(headers, body)
    assert_equal('gzip', headers['Content-Encoding'])
    assert_equal('application/octet-stream', headers['Content-Type'])
    assert_equal(Base64.strict_encode64('build'), headers['X-Zerocracy-Meta'])
    assert_equal(body.bytesize.to_s, headers['Content-Length'])
    refute_empty(body)
    Zlib::GzipReader.zcat(StringIO.new(body))
  end

  def fake_baza(compress: true)
    BazaRb.new('example.org', 443, '000', loog: Loog::NULL, compress:)
  end
end
