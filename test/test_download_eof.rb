# frozen_string_literal: true

# SPDX-FileCopyrightText: Copyright (c) 2024-2026 Zerocracy
# SPDX-License-Identifier: MIT

require_relative '../lib/baza-rb'
require_relative 'test__helper'

class TestDownloadEof < Minitest::Test
  def test_finishes_at_the_unknown_length_boundary
    part(0, 'abc', 'bytes 0-2/*')
    part(3, 'de', 'bytes 3-4/*')
    boundary(5, 'bytes */5')
    assert_equal('abcde', client.pull(42))
    assert_requested(:get, 'https://example.org/pull/42.fb', times: 3)
  end

  def test_rejects_inconsistent_length_at_eof
    part(0, 'abc', 'bytes 0-2/*')
    ['bytes */2', 'bytes */4', 'items */3', 'bytes */3junk', nil].each do |value|
      boundary(3, value)
      failure = assert_raises(BazaRb::ServerFailure) { client.pull(42) }
      assert_includes(failure.message, 'GET')
      assert_includes(failure.message, '#416')
    end
  end

  def test_accepts_decimal_offsets_with_leading_zeroes
    part(0, 'abc', 'bytes 00-002/*')
    boundary(3, 'bytes */003')
    assert_equal('abc', client.pull(42))
  end

  def test_known_total_cannot_shrink
    part(0, 'abc', 'bytes 0-2/8')
    boundary(3, 'bytes */3')
    assert_raises(BazaRb::ServerFailure) { client.pull(42) }
  end

  def test_remembers_an_earlier_total
    part(0, 'abc', 'bytes 0-2/8')
    part(3, 'de', 'bytes 3-4/*')
    boundary(5, 'bytes */5')
    assert_raises(BazaRb::ServerFailure) { client.pull(42) }
  end

  def test_malformed_slices_cannot_prove_completion
    part(0, 'abc', 'bytes 0-4/*')
    boundary(3, 'bytes */3')
    assert_raises(BazaRb::ServerFailure) { client.pull(42) }
  end

  private

  def client
    BazaRb.new('example.org', 443, '000', compress: false, retries: 0)
  end

  def part(start, body, range)
    stub_request(:get, 'https://example.org/pull/42.fb')
      .with(headers: { 'Range' => "bytes=#{start}-" })
      .to_return(status: 206, body:, headers: { 'Content-Range' => range, 'Content-Length' => body.bytesize.to_s })
  end

  def boundary(offset, value)
    stub_request(:get, 'https://example.org/pull/42.fb')
      .with(headers: { 'Range' => "bytes=#{offset}-" })
      .to_return(status: 416, body: 'range error', headers: value ? { 'Content-Range' => value } : {})
  end
end
