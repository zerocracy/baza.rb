# frozen_string_literal: true

# SPDX-FileCopyrightText: Copyright (c) 2024-2026 Zerocracy
# SPDX-License-Identifier: MIT

require 'loog'
require_relative '../lib/baza-rb'
require_relative 'test__helper'

# Upload accounting through the public durable API.
class TestUploadTotals < Minitest::Test
  def test_reports_a_single_request
    log = Loog::Buffer.new
    stub_request(:put, 'https://example.org/durables/42').to_return(status: 200, body: 'OK')
    Tempfile.create do |file|
      file.write('abcdef')
      file.flush
      BazaRb.new('example.org', 443, '000', compress: false, loog: log).durable_save(42, file.path)
    end
    assert_includes(log.to_s, 'Uploaded 6 bytes to https://example.org/durables/42 (6 body bytes in 1 successful PUT)')
  end

  def test_resume_includes_the_acknowledged_prefix
    log = upload(false, 1)
    assert_includes(log, 'Uploaded 6 bytes')
    assert_includes(log, '6 body bytes in 4 successful PUTs')
  end

  def test_replay_reports_acknowledged_bytes
    log = upload(false, 2)
    assert_includes(log, 'Uploaded 6 bytes')
    assert_includes(log, '8 body bytes in 5 successful PUTs')
  end

  def test_compressed_replay_reports_wire_bytes
    assert_includes(upload(true, 2), 'Uploaded 6 bytes')
  end

  private

  def upload(compress, failed)
    log = Loog::Buffer.new
    sizes = []
    sequence = []
    stub_request(:put, 'https://example.org/durables/42').to_return do |request|
      sequence << request.headers.fetch('X-Zerocracy-Chunk')
      if sequence.size == failed + 1
        { status: 400, headers: { 'X-Zerocracy-Flash' => "Expecting chunk #1 (2b are here), received ##{failed}" } }
      else
        sizes << request.body.bytesize
        { status: 200, body: 'OK' }
      end
    end
    Tempfile.create do |file|
      file.write('abcdef')
      file.flush
      BazaRb.new('example.org', 443, '000', compress:, loog: log, retries: 1, pause: 0)
        .durable_save(42, file.path, chunk_size: 2)
    end
    assert_equal(failed == 1 ? %w[0 1 1 2 3] : %w[0 1 2 1 2 3], sequence)
    assert_includes(log.to_s, "#{sizes.sum} body bytes in #{sizes.size} successful PUTs")
    log.to_s
  end
end
