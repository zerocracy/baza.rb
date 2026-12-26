# frozen_string_literal: true

# SPDX-FileCopyrightText: Copyright (c) 2024-2026 Zerocracy
# SPDX-License-Identifier: MIT

require_relative '../lib/baza-rb'
require_relative 'test__helper'

class TestUploadFeedback < Minitest::Test
  def test_unfragmented_push_is_not_replayed
    stub_request(:put, 'https://example.org/push/report')
      .to_return(status: 400, headers: { 'X-Zerocracy-Flash' => 'Expecting chunk #0' })
    failure = assert_raises(BazaRb::ServerFailure) { client.push('report', 'abcd', [], chunk_size: 4) }
    assert_includes(failure.message, 'PUT')
    assert_includes(failure.message, 'Expecting chunk #0')
    assert_requested(:put, 'https://example.org/push/report', times: 1)
  end

  def test_honors_the_http_retry_limit
    [429, 499, 503].each do |code|
      WebMock.reset!
      stub_request(:put, 'https://example.org/push/report')
        .with(headers: { 'X-Zerocracy-Chunk' => '0' })
        .to_return(status: code, headers: { 'X-Zerocracy-Flash' => 'Expecting chunk #0' })
      failure = assert_raises(BazaRb::ServerFailure) { client.push('report', 'abcd', [], chunk_size: 2) }
      assert_includes(failure.message, 'PUT')
      assert_includes(failure.message, "##{code}")
      assert_requested(:put, 'https://example.org/push/report', times: 2)
    end
  end

  def test_a_request_timeout_is_not_a_rewind
    stub_request(:put, 'https://example.org/push/report')
      .to_return(status: 408, headers: { 'X-Zerocracy-Flash' => 'Expecting chunk #0' })
    assert_raises(BazaRb::ServerFailure) { client.push('report', 'abcd', [], chunk_size: 2) }
    assert_requested(:put, 'https://example.org/push/report', times: 1)
  end

  def test_restarts_a_chunked_upload
    chunks = []
    stub_request(:put, 'https://example.org/push/report').to_return do |request|
      chunks << request.headers.fetch('X-Zerocracy-Chunk')
      if chunks.length == 2
        { status: 400, headers: { 'X-Zerocracy-Flash' => 'Expecting chunk #0' } }
      else
        { status: 200 }
      end
    end
    client.push('report', 'abcd', [], chunk_size: 2)
    assert_equal(%w[0 1 0 1 2], chunks)
  end

  private

  def client
    BazaRb.new('example.org', 443, '000', compress: false, retries: 1, pause: 0)
  end
end
