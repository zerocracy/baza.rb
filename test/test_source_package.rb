# frozen_string_literal: true

# SPDX-FileCopyrightText: Copyright (c) 2024-2026 Zerocracy
# SPDX-License-Identifier: MIT

require 'fileutils'
require 'open3'
require 'rubygems/package'
require 'tmpdir'
require_relative 'test__helper'

# RubyGems packaging from extracted release sources.
class TestSourcePackage < Minitest::Test
  def test_builds_from_release_sources
    Dir.mktmpdir do |dir|
      %w[baza.rb.gemspec lib README.md LICENSE.txt].each do |path|
        FileUtils.cp_r(File.expand_path("../#{path}", __dir__), dir)
      end
      File.write(File.join(dir, 'pact.json'), '{}')
      File.write(File.join(dir, 'BazaRb-Zerocracy.json'), '{}')
      output, status = Open3.capture2e(
        Gem.ruby, '-S', 'gem', 'build', 'baza.rb.gemspec', '--output', 'baza.gem', chdir: dir
      )
      assert_predicate(status, :success?, output)
      files = Gem::Package.new(File.join(dir, 'baza.gem')).contents
      assert_includes(files, 'lib/baza-rb.rb')
      assert_includes(files, 'lib/baza-rb/version.rb')
      assert_includes(files, 'pact.json')
      refute_includes(files, 'BazaRb-Zerocracy.json')
    end
  end
end
