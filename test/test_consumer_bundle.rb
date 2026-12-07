# frozen_string_literal: true

# SPDX-FileCopyrightText: Copyright (c) 2024-2026 Zerocracy
# SPDX-License-Identifier: MIT

require 'bundler'
require 'open3'
require 'tmpdir'
require_relative 'test__helper'

# Loads the two shipped entry points in a bundle containing just the gem.
class TestConsumerBundle < Minitest::Test
  def test_loads_the_clients
    Dir.mktmpdir do |dir|
      manifest = File.join(dir, 'Gemfile')
      File.write(manifest, <<~GEMFILE)
        source 'https://rubygems.org'
        gem 'baza.rb', path: #{File.expand_path('..', __dir__).dump}
      GEMFILE
      script = "require 'baza-rb'; require 'baza-rb/fake'; abort unless BazaRb::Fake.new.pull(1).is_a?(String)"
      Bundler.with_unbundled_env do
        output, status = Open3.capture2e({ 'BUNDLE_GEMFILE' => manifest }, Gem.ruby, '-rbundler/setup', '-e', script)
        assert_predicate(status, :success?, output)
      end
    end
  end
end
