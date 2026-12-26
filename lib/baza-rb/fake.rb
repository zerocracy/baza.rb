# frozen_string_literal: true

# SPDX-FileCopyrightText: Copyright (c) 2024-2026 Zerocracy
# SPDX-License-Identifier: MIT

require 'factbase'
require 'fileutils'
require_relative '../baza-rb'
require_relative 'version'

# Fake implementation of the Zerocracy API client for testing.
#
# This class implements the same public interface as BazaRb but doesn't
# make any network connections. Instead, it returns predefined fake values
# and validates inputs to help catch errors during testing.
#
# @example Using in tests
#   baza = BazaRb::Fake.new
#   assert_equal 'torvalds', baza.whoami
#   assert_equal 42, baza.push('test-job', 'data', [])
#
# Author:: Yegor Bugayenko (yegor256@gmail.com)
# Copyright:: Copyright (c) 2024-2026 Yegor Bugayenko
# License:: MIT
class BazaRb::Fake
  # Get GitHub login name of the logged in user.
  #
  # @return [String] Always returns 'torvalds' for testing
  def whoami
    'torvalds'
  end

  # Push factbase to the server.
  #
  # @param [String] name The unique name of the job on the server
  # @param [String] data The binary data to push to the server
  # @param [Array<String>] meta List of metadata strings to attach to the job
  # @param [Integer] chunk_size Size of each chunk in bytes (accepted for signature parity with BazaRb#push)
  # @return [Integer] Always returns 42 as the fake job ID
  def push(name, data, meta, chunk_size: BazaRb::DEFAULT_CHUNK_SIZE)
    checkname(name, 'The "name" of the job')
    raise(RuntimeError, 'The "data" of the job is nil') if data.nil?
    raise(RuntimeError, 'The data must be non-empty') if data.empty?
    raise(RuntimeError, 'The meta must be an array') unless meta.is_a?(Array)
    checkchunk(chunk_size)
    42
  end

  # Pull factbase from the server.
  #
  # @param [Integer] id The ID of the job on the server
  # @return [String] Returns an empty factbase export for testing
  def pull(id)
    checkid(id)
    Factbase.new.export
  end

  # Check if the job with this ID is finished already.
  #
  # @param [Integer] id The ID of the job on the server
  # @return [Boolean] Always returns TRUE for testing
  def finished?(id)
    checkid(id)
    true
  end

  # Read and return the stdout of the job.
  #
  # @param [Integer] id The ID of the job on the server
  # @return [String] The stdout, as a text
  def stdout(id)
    checkid(id)
    'Fake stdout output'
  end

  # Read and return the exit code of the job.
  #
  # @param [Integer] id The ID of the job on the server
  # @return [Integer] The exit code
  def exit_code(id)
    checkid(id)
    0
  end

  # Read and return the verification verdict of the job.
  #
  # @param [Integer] id The ID of the job on the server
  # @return [String] The verdict
  def verified(id)
    checkid(id)
    'fake-verdict'
  end

  # Lock the name.
  #
  # @param [String] name The name of the job on the server
  # @param [String] owner The owner of the lock (any string)
  def lock(name, owner)
    checkname(name, 'The "pname" of the product')
    checkowner(owner)
  end

  # Unlock the name.
  #
  # @param [String] name The name of the job on the server
  # @param [String] owner The owner of the lock (any string)
  def unlock(name, owner)
    checkname(name, 'The "pname" of the job')
    checkowner(owner)
  end

  # Get the ID of the job by the name.
  #
  # @param [String] name The name of the job on the server
  # @return [Integer] The ID of the job on the server
  def recent(name)
    checkname(name, 'The "name" of the job')
    42
  end

  # Check whether the name of the job exists on the server.
  #
  # @param [String] name The name of the job on the server
  # @return [Boolean] TRUE if such name exists
  def name_exists?(name)
    checkname(name, 'The "pname" of the product')
    true
  end

  # Find a single durable.
  #
  # @param [String] pname The name of the job on the server
  # @param [String] file The file name
  # @return [Integer] Always returns 42 as the fake durable ID
  def durable_find(pname, file)
    checkname(pname, 'The "pname"')
    raise(RuntimeError, 'The "file" is nil') if file.nil?
    raise(RuntimeError, 'The "file" must be a String') unless file.is_a?(String)
    raise(RuntimeError, 'The "file" may not be empty') if file.empty?
    42
  end

  # Place a single durable file on the server.
  #
  # @param [String] pname The name of the job on the server
  # @param [String] file The path to the file to upload
  # @return [Integer] Always returns 42 as the fake durable ID
  def durable_place(pname, file)
    checkname(pname, 'The "pname" of the durable')
    checkfile(file)
    42
  end

  # Save a single durable from local file to server.
  #
  # @param [Integer] id The ID of the durable
  # @param [String] file The file to upload
  # @param [Integer] chunk_size Size of each chunk in bytes (accepted for signature parity with BazaRb#durable_save)
  def durable_save(id, file, chunk_size: BazaRb::DEFAULT_CHUNK_SIZE)
    checkid(id)
    checkfile(file)
    checkchunk(chunk_size)
  end

  # Load a single durable from server to local file.
  #
  # @param [Integer] id The ID of the durable
  # @param [String] file The local file path to save the downloaded durable
  def durable_load(id, file)
    checkid(id)
    raise(RuntimeError, 'The "file" of the durable is nil') if file.nil?
    raise(RuntimeError, 'The "file" of the durable must be a String') unless file.is_a?(String)
    FileUtils.mkdir_p(File.dirname(file))
    File.write(file, '')
  end

  # Lock a single durable.
  #
  # @param [Integer] id The ID of the durable
  # @param [String] owner The owner of the lock
  def durable_lock(id, owner)
    checkid(id)
    checkowner(owner)
  end

  # Unlock a single durable.
  #
  # @param [Integer] id The ID of the durable
  # @param [String] owner The owner of the lock
  def durable_unlock(id, owner)
    checkid(id)
    checkowner(owner)
  end

  # Get current balance of the authenticated user.
  #
  # @return [Float] Always returns 3.14 zents for testing
  def balance
    3.14
  end

  # Transfer funds to another user.
  #
  # @param [String] recipient GitHub username of the recipient
  # @param [Float] amount The amount to transfer in ƶ (zents)
  # @param [String] summary The description/reason for the payment
  # @param [Integer] job Optional job ID to associate with this transfer
  # @param [String] badge Optional idempotency key for deduping the payment
  # @return [Integer] Always returns 42 as the fake receipt ID
  def transfer(recipient, amount, summary, job: nil, badge: nil)
    raise(RuntimeError, 'The "recipient" is nil') if recipient.nil?
    raise(RuntimeError, 'The "recipient" must be a String') unless recipient.is_a?(String)
    raise(RuntimeError, "The recipient #{recipient.inspect} is not valid") unless recipient.match?(/\A[a-zA-Z0-9-]+\z/)
    raise(RuntimeError, 'The "amount" is nil') if amount.nil?
    unless amount.is_a?(Float) || amount.is_a?(BigDecimal)
      raise(RuntimeError, 'The "amount" must be Float or BigDecimal')
    end
    raise(RuntimeError, 'The "amount" must be positive') unless amount.positive?
    raise(RuntimeError, 'The "summary" is nil') if summary.nil?
    raise(RuntimeError, "The summary #{summary.inspect} is empty") if summary.empty?
    checkid(job) unless job.nil?
    raise(RuntimeError, 'The "badge" must be a String') if !badge.nil? && !badge.is_a?(String)
    raise(RuntimeError, 'The "amount" must be positive') if BigDecimal(amount.to_s) < BigDecimal('0.000001')
    42
  end

  # Pay a fee associated with a job.
  #
  # @param [String] tab The category/type of the fee
  # @param [Float, BigDecimal] amount The fee amount in ƶ (zents)
  # @param [String] summary The description/reason for the fee
  # @param [Integer] job The ID of the job this fee is for
  # @return [Integer] Always returns 42 as the fake receipt ID
  def fee(tab, amount, summary, job)
    raise(RuntimeError, 'The "tab" is nil') if tab.nil?
    raise(RuntimeError, 'The "tab" must be a String') unless tab.is_a?(String)
    raise(RuntimeError, 'The "tab" may not be empty') if tab.empty?
    raise(RuntimeError, 'The "amount" is nil') if amount.nil?
    unless amount.is_a?(Float) || amount.is_a?(BigDecimal)
      raise(RuntimeError, 'The "amount" must be Float or BigDecimal')
    end
    raise(RuntimeError, 'The "amount" must be positive') unless amount.positive?
    raise(RuntimeError, 'The "job" is nil') if job.nil?
    raise(RuntimeError, 'The "job" must be Integer') unless job.is_a?(Integer)
    raise(RuntimeError, 'The "job" must be positive') unless job.positive?
    raise(RuntimeError, 'The "summary" is nil') if summary.nil?
    raise(RuntimeError, "The summary #{summary.inspect} is empty") if summary.empty?
    raise(RuntimeError, 'The "amount" must be positive') if BigDecimal(amount.to_s) < BigDecimal('0.000001')
    42
  end

  # Enter a valve to cache or retrieve a computation result.
  #
  # @param [String] name Name of the job
  # @param [String] badge Unique identifier for this valve
  # @param [String] why The reason/description for entering this valve
  # @param [nil|Integer] job Optional job ID to associate with this valve
  # @yield Block that computes the result
  # @return [String] Always executes and returns the block's result
  def enter(name, badge, why, job)
    checkname(name, 'The "pname"')
    raise(RuntimeError, 'The "badge" is nil') if badge.nil?
    raise(RuntimeError, 'The "badge" must be a String') unless badge.is_a?(String)
    raise(RuntimeError, 'The "badge" may not be empty') if badge.empty?
    raise(RuntimeError, "The badge '#{badge}' is not valid") unless badge.match?(/\A[a-zA-Z0-9_.-]+\z/)
    raise(RuntimeError, 'The "why" is nil') if why.nil?
    raise(RuntimeError, 'The "why" must be a String') unless why.is_a?(String)
    raise(RuntimeError, 'The "why" may not be empty') if why.empty?
    checkid(job) unless job.nil?
    yield
  end

  # Get CSRF token from the server for authenticated requests.
  #
  # @return [String] Always returns 'fake-csrf-token' for testing
  def csrf
    'fake-csrf-token'
  end

  private

  def checkchunk(chunk_size)
    raise(RuntimeError, 'The "chunk_size" must be a positive Integer') unless chunk_size.is_a?(Integer)
    raise(RuntimeError, 'The "chunk_size" must be a positive Integer') unless chunk_size.positive?
  end

  def checkname(name, label)
    raise(RuntimeError, "#{label} is nil") if name.nil?
    raise(RuntimeError, "#{label} must be a String") unless name.is_a?(String)
    raise(RuntimeError, "#{label} may not be empty") if name.empty?
    raise(RuntimeError, "The name #{name.inspect} is not valid") unless name.match?(/\A[a-z0-9-]+\z/)
    raise(RuntimeError, "The name #{name.inspect} is too long") if name.length > 32
  end

  def checkid(id)
    raise(RuntimeError, 'The ID must be an Integer') unless id.is_a?(Integer)
    raise(RuntimeError, 'The ID must be positive') unless id.positive?
  end

  def checkowner(owner)
    raise(RuntimeError, 'The "owner" of the lock is nil') if owner.nil?
    raise(RuntimeError, 'The "owner" of the lock must be a String') unless owner.is_a?(String)
    raise(RuntimeError, 'The "owner" of the lock may not be empty') if owner.empty?
    raise(RuntimeError, "The owner #{owner.inspect} is not valid") unless owner.match?(/\A.+\z/)
  end

  def checkfile(file)
    raise(RuntimeError, 'The "file" of the durable is nil') if file.nil?
    raise(RuntimeError, 'The "file" of the durable must be a String') unless file.is_a?(String)
    raise(RuntimeError, 'The file must exist') unless File.exist?(file)
  end
end
