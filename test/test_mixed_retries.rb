# frozen_string_literal: true

# SPDX-FileCopyrightText: Copyright (c) 2024-2026 Zerocracy
# SPDX-License-Identifier: MIT

require_relative '../lib/baza-rb'
require_relative 'test__helper'

class TestMixedRetries < Minitest::Test
  def test_http_failure_then_timeout_uses_one_retry
    url = 'https://example.org/whoami'
    stub_request(:get, url).to_return(status: 503).then.to_timeout.then.to_return(body: 'octocat')
    client = BazaRb.new('example.org', 443, 'test', retries: 1, pause: 0)
    assert_raises(BazaRb::TimedOut) { client.whoami }
    assert_requested(:get, url, times: 2)
  end

  def test_timeout_then_http_failure_uses_one_retry
    url = 'https://example.org/whoami'
    stub_request(:get, url).to_timeout.then.to_return(status: 503).then.to_return(body: 'octocat')
    client = BazaRb.new('example.org', 443, 'test', retries: 1, pause: 0)
    assert_raises(BazaRb::ServerFailure) { client.whoami }
    assert_requested(:get, url, times: 2)
  end

  def test_recovers_when_another_retry_is_available
    url = 'https://example.org/whoami'
    stub_request(:get, url).to_return(status: 429).then.to_timeout.then.to_return(body: 'octocat')
    assert_equal('octocat', BazaRb.new('example.org', 443, 'test', retries: 2, pause: 0).whoami)
    assert_requested(:get, url, times: 3)
  end
end
