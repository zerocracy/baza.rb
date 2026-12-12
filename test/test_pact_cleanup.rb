# frozen_string_literal: true

# SPDX-FileCopyrightText: Copyright (c) 2024-2026 Zerocracy
# SPDX-License-Identifier: MIT

require 'socket'
require 'tmpdir'
require_relative 'pact_helper'
require_relative 'test__helper'

# Tests the lifecycle of the mock server used by the consumer contracts.
class TestPactCleanup < Minitest::Test
  include PactV2Minitest

  def test_returns_the_consumer_block_value
    Dir.mktmpdir do |dir|
      @config = Pact::V2::Consumer::PactConfig.new(
        :http, consumer_name: 'Lifecycle', provider_name: 'Example', opts: { pact_dir: dir, log_level: :error }
      )
      interaction('successful request').with_request(method: 'GET', path: '/expected').will_respond_with(status: 200)
      sentinel = Object.new
      assert_same(
        sentinel,
        execute do |server|
          TCPSocket.open('127.0.0.1', server.port) do |socket|
            socket.write("GET /expected HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
            assert_match(%r{\AHTTP/1\.[01] 200 }, socket.gets)
          end
          sentinel
        end
      )
    end
  end

  def test_releases_the_mock_server_after_a_mismatch
    interaction('request that never arrives')
      .with_request(method: 'GET', path: '/expected')
      .will_respond_with(status: 200)
    port = nil
    assert_includes(assert_raises(RuntimeError) { execute { |server| port = server.port } }.message, 'Pact mismatch')
    assert_raises(Errno::ECONNREFUSED) { TCPSocket.open('127.0.0.1', port, &:close) }
  end
end
