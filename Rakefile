# frozen_string_literal: true

# SPDX-FileCopyrightText: Copyright (c) 2024-2026 Zerocracy
# SPDX-License-Identifier: MIT

require 'os'
require 'qbash'
require 'rake'
require 'rake/clean'
require 'rubygems'
require 'shellwords'

def name
  @name ||= File.basename(Dir['*.gemspec'].first, '.*')
end

def version
  Gem::Specification.load(Dir['*.gemspec'].first).version
end

task default: %i[clean test picks rubocop yard]

require 'rake/testtask'
desc 'Clean reports from the previous test run'
task :clean_test_reports do
  Rake::Cleaner.cleanup_files(['coverage', 'BazaRb-Zerocracy.json'])
end

desc 'Run all unit tests'
Rake::TestTask.new(test: :clean_test_reports) do |t|
  t.libs << 'lib' << 'test'
  t.pattern = 'test/**/test_*.rb'
  t.warning = true
  t.options = ARGV.join(' ').match(/(?:^| )(-- .*)$/)
end

desc 'Run them via Ruby, one by one'
task :picks do
  next if OS.windows?
  Dir['lib/**/*.rb'].each do |f|
    qbash("bundle exec ruby #{Shellwords.escape(f)} -- --offline", stdout: $stdout, env: { 'RACK_ENV' => 'picks' })
  end
end

require 'yard'
desc 'Build Yard documentation'
YARD::Rake::YardocTask.new do |t|
  t.files = ['lib/**/*.rb']
  t.options = ['--fail-on-warning']
end

require 'rubocop/rake_task'
desc 'Run RuboCop on all directories'
RuboCop::RakeTask.new(:rubocop) do |task|
  task.fail_on_error = true
end
