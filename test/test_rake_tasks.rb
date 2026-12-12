# frozen_string_literal: true

# SPDX-FileCopyrightText: Copyright (c) 2024-2026 Zerocracy
# SPDX-License-Identifier: MIT

require 'fileutils'
require 'open3'
require 'tmpdir'
require_relative 'test__helper'

# Verifies that discovering Rake tasks preserves the previous test output.
class TestRakeTasks < Minitest::Test
  def test_keeps_reports_when_listing_tasks
    Dir.mktmpdir do |dir|
      FileUtils.cp(File.expand_path('../Rakefile', __dir__), dir)
      report = File.join(dir, 'BazaRb-Zerocracy.json')
      File.write(report, '{}')
      out, status = Open3.capture2e(Gem.ruby, '-S', 'rake', '-T', chdir: dir)
      assert_predicate(status, :success?, out)
      assert_path_exists(report)
      assert_equal('{}', File.read(report))
    end
  end
end
