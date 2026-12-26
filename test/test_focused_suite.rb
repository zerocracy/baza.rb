# frozen_string_literal: true

# SPDX-FileCopyrightText: Copyright (c) 2024-2026 Zerocracy
# SPDX-License-Identifier: MIT

require 'fileutils'
require 'open3'
require 'tmpdir'
require_relative 'test__helper'

# A focused unit run should not need or edit an earlier consumer contract.
class TestFocusedSuite < Minitest::Test
  def test_runs_a_filtered_unit
    Dir.mktmpdir do |dir|
      root = File.expand_path('..', __dir__)
      %w[lib test].each { |subdir| FileUtils.cp_r(File.join(root, subdir), dir) }
      pact = File.join(dir, 'BazaRb-Zerocracy.json')
      cmd = [RbConfig.ruby, File.join(dir, 'test/test_baza.rb'), '--name', 'test_version_is_set', '--', '--no-cov']
      output, status = Open3.capture2e(*cmd)
      assert_predicate(status, :success?, output)
      refute_path_exists(pact)
      File.write(pact, '{"note":"previous run"}')
      output, status = Open3.capture2e(*cmd)
      assert_predicate(status, :success?, output)
      assert_equal('{"note":"previous run"}', File.read(pact))
    end
  end
end
