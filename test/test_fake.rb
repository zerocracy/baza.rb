# frozen_string_literal: true

# SPDX-FileCopyrightText: Copyright (c) 2024-2026 Zerocracy
# SPDX-License-Identifier: MIT

require_relative 'test__helper'

require_relative '../lib/baza-rb/fake'

# Test fake object.
# Author:: Yegor Bugayenko (yegor256@gmail.com)
# Copyright:: Copyright (c) 2024-2026 Yegor Bugayenko
# License:: MIT
class TestFake < Minitest::Test
  def test_whoami
    refute_nil(BazaRb::Fake.new.whoami)
  end

  def test_balance
    refute_nil(BazaRb::Fake.new.balance)
  end

  def test_pull
    refute_nil(BazaRb::Fake.new.pull(42))
  end

  def test_push
    assert_equal(42, BazaRb::Fake.new.push('test-job', 'test-data', []))
  end

  def test_push_accepts_chunk_size_kwarg
    assert_equal(42, BazaRb::Fake.new.push('test-job', 'test-data', [], chunk_size: 1024))
  end

  def test_fake_uploads_reject_invalid_chunk_sizes
    fake = BazaRb::Fake.new
    Tempfile.create('payload') do |file|
      [0, -1, 1.5, '4', nil].each do |size|
        assert_raises(RuntimeError) { fake.push('test-job', 'data', [], chunk_size: size) }
        assert_raises(RuntimeError) { fake.durable_save(42, file.path, chunk_size: size) }
      end
    end
  end

  def test_push_raises_when_data_is_nil
    assert_equal(
      'The "data" of the job is nil',
      assert_raises(RuntimeError) { BazaRb::Fake.new.push('test-job', nil, []) }.message
    )
  end

  def test_push_raises_when_name_is_nil
    assert_equal(
      'The "name" of the job is nil',
      assert_raises(RuntimeError) { BazaRb::Fake.new.push(nil, 'test-data', []) }.message
    )
  end

  def test_push_raises_when_name_is_empty
    assert_equal(
      'The "name" of the job may not be empty',
      assert_raises(RuntimeError) { BazaRb::Fake.new.push('', 'test-data', []) }.message
    )
  end

  def test_finished
    assert(BazaRb::Fake.new.finished?(42))
  end

  def test_stdout
    assert_equal('Fake stdout output', BazaRb::Fake.new.stdout(42))
  end

  def test_exit_code
    assert_equal(0, BazaRb::Fake.new.exit_code(42))
  end

  def test_verified
    assert_equal('fake-verdict', BazaRb::Fake.new.verified(42))
  end

  def test_lock_unlock
    baza = BazaRb::Fake.new
    baza.lock('test-job', 'test-owner')
    baza.unlock('test-job', 'test-owner')
  end

  def test_lock_accepts_owner_with_spaces
    baza = BazaRb::Fake.new
    baza.lock('pact1', 'Jeff Lebowski')
    baza.unlock('pact1', 'Jeff Lebowski')
  end

  def test_lock_raises_when_owner_is_nil
    assert_equal(
      'The "owner" of the lock is nil',
      assert_raises(RuntimeError) { BazaRb::Fake.new.lock('pact1', nil) }.message
    )
  end

  def test_lock_raises_when_owner_is_empty
    assert_equal(
      'The "owner" of the lock may not be empty',
      assert_raises(RuntimeError) { BazaRb::Fake.new.lock('pact1', '') }.message
    )
  end

  def test_unlock_raises_when_owner_is_nil
    assert_equal(
      'The "owner" of the lock is nil',
      assert_raises(RuntimeError) { BazaRb::Fake.new.unlock('pact1', nil) }.message
    )
  end

  def test_unlock_raises_when_owner_is_empty
    assert_equal(
      'The "owner" of the lock may not be empty',
      assert_raises(RuntimeError) { BazaRb::Fake.new.unlock('pact1', '') }.message
    )
  end

  def test_lock_unlock_accepts_any_non_empty_owner
    baza = BazaRb::Fake.new
    baza.lock('test-job', 'Jeff Lebowski')
    baza.unlock('test-job', 'jeff@example.com')
  end

  def test_recent
    assert_equal(42, BazaRb::Fake.new.recent('test-job'))
  end

  def test_name_exists
    assert(BazaRb::Fake.new.name_exists?('test-job'))
  end

  def test_durable_operations
    baza = BazaRb::Fake.new
    Dir.mktmpdir do |tmp|
      f = File.join(tmp, 'test.bin')
      File.write(f, 'hello')
      baza.durable_place('test-job', f)
      baza.durable_save(42, f)
      baza.durable_load(42, f)
      baza.durable_lock(42, 'test-owner')
      baza.durable_unlock(42, 'test-owner')
    end
  end

  def test_durable_place_rejects_oversized_file
    Dir.mktmpdir do |tmp|
      f = File.join(tmp, 'test.bin')
      File.write(f, 'x' * 1025)
      assert_equal(
        "The file '#{f}' is too big (1025 bytes) for durable_place(), use durable_save() instead",
        assert_raises(RuntimeError) { BazaRb::Fake.new.durable_place('test-job', f) }.message
      )
    end
  end

  def test_durable_place_accepts_file_at_limit
    Dir.mktmpdir do |tmp|
      f = File.join(tmp, 'test.bin')
      File.write(f, 'x' * 1024)
      assert_equal(42, BazaRb::Fake.new.durable_place('test-job', f))
    end
  end

  def test_durable_save_accepts_oversized_file
    Dir.mktmpdir do |tmp|
      f = File.join(tmp, 'test.bin')
      File.write(f, 'x' * 1025)
      assert_nil(BazaRb::Fake.new.durable_save(42, f))
    end
  end

  def test_durable_lock_accepts_owner_with_email_shape
    baza = BazaRb::Fake.new
    baza.durable_lock(42, 'jeff@example.com')
    baza.durable_unlock(42, 'jeff@example.com')
  end

  def test_durable_lock_raises_when_owner_is_nil
    assert_equal(
      'The "owner" of the lock is nil',
      assert_raises(RuntimeError) { BazaRb::Fake.new.durable_lock(42, nil) }.message
    )
  end

  def test_durable_lock_raises_when_owner_is_empty
    assert_equal(
      'The "owner" of the lock may not be empty',
      assert_raises(RuntimeError) { BazaRb::Fake.new.durable_lock(42, '') }.message
    )
  end

  def test_durable_unlock_raises_when_owner_is_nil
    assert_equal(
      'The "owner" of the lock is nil',
      assert_raises(RuntimeError) { BazaRb::Fake.new.durable_unlock(42, nil) }.message
    )
  end

  def test_durable_unlock_raises_when_owner_is_empty
    assert_equal(
      'The "owner" of the lock may not be empty',
      assert_raises(RuntimeError) { BazaRb::Fake.new.durable_unlock(42, '') }.message
    )
  end

  def test_durable_lock_unlock_any_owner
    baza = BazaRb::Fake.new
    baza.durable_lock(42, 'Jeff Lebowski')
    baza.durable_unlock(42, 'jeff@example.com')
  end

  def test_durable_save_accepts_chunk_size_kwarg
    baza = BazaRb::Fake.new
    Dir.mktmpdir do |tmp|
      f = File.join(tmp, 'test.bin')
      File.write(f, 'hello')
      baza.durable_save(42, f, chunk_size: 1024)
    end
  end

  def test_durable_load_creates_target
    baza = BazaRb::Fake.new
    Dir.mktmpdir do |tmp|
      target = File.join(tmp, 'new', 'nested', 'not-yet-written.bin')
      refute_path_exists(target)
      baza.durable_load(42, target)
      assert_path_exists(target)
      assert_equal('', File.read(target))
    end
  end

  def test_durable_find_accepts_nonexistent_file_name
    assert_equal(42, BazaRb::Fake.new.durable_find('test-job', 'remote.bin'))
  end

  def test_durable_find_rejects_nil_file_name
    assert_equal(
      'The "file" is nil',
      assert_raises(RuntimeError) { BazaRb::Fake.new.durable_find('test-job', nil) }.message
    )
  end

  def test_durable_find_rejects_empty_file_name
    assert_equal(
      'The "file" may not be empty',
      assert_raises(RuntimeError) { BazaRb::Fake.new.durable_find('test-job', '') }.message
    )
  end

  def test_durable_load_raises_when_file_is_nil
    assert_equal(
      'The "file" of the durable is nil',
      assert_raises(RuntimeError) { BazaRb::Fake.new.durable_load(42, nil) }.message
    )
  end

  def test_durable_place_raises_when_file_is_nil
    assert_equal(
      'The "file" of the durable is nil',
      assert_raises(RuntimeError) { BazaRb::Fake.new.durable_place('valid-pname', nil) }.message
    )
  end

  def test_durable_save_raises_when_file_is_nil
    assert_equal(
      'The "file" of the durable is nil',
      assert_raises(RuntimeError) { BazaRb::Fake.new.durable_save(42, nil) }.message
    )
  end

  def test_durable_place_raises_on_empty_string
    assert_equal(
      'The file must exist',
      assert_raises(RuntimeError) { BazaRb::Fake.new.durable_place('valid-pname', '') }.message
    )
  end

  def test_durable_save_raises_on_empty_string
    assert_equal('The file must exist', assert_raises(RuntimeError) { BazaRb::Fake.new.durable_save(42, '') }.message)
  end

  def test_durable_place_raises_on_missing_file
    assert_equal(
      'The file must exist',
      assert_raises(RuntimeError) { BazaRb::Fake.new.durable_place('valid-pname', '/path/to/absent/file.txt') }.message
    )
  end

  def test_durable_save_raises_on_missing_file
    assert_equal(
      'The file must exist',
      assert_raises(RuntimeError) { BazaRb::Fake.new.durable_save(42, '/path/to/absent/file.txt') }.message
    )
  end

  def test_durable_place_raises_when_file_is_empty
    Dir.mktmpdir do |tmp|
      f = File.join(tmp, 'empty.bin')
      File.write(f, '')
      assert_equal(
        'The file must be non-empty',
        assert_raises(RuntimeError) { BazaRb::Fake.new.durable_place('valid-pname', f) }.message
      )
    end
  end

  def test_durable_save_raises_when_file_is_empty
    Dir.mktmpdir do |tmp|
      f = File.join(tmp, 'empty.bin')
      File.write(f, '')
      assert_equal(
        'The file must be non-empty',
        assert_raises(RuntimeError) { BazaRb::Fake.new.durable_save(42, f) }.message
      )
    end
  end

  def test_transfer
    assert_equal(42, BazaRb::Fake.new.transfer('recipient', 1.0, 'test-payment'))
  end

  def test_transfer_rejects_multiline_recipient
    assert_equal(
      'The recipient "recipient\nbad value" is not valid',
      assert_raises(RuntimeError) { BazaRb::Fake.new.transfer("recipient\nbad value", 1.0, 'test-payment') }.message
    )
  end

  def test_transfer_accepts_job_kwarg
    assert_equal(42, BazaRb::Fake.new.transfer('recipient', 1.0, 'test-payment', job: 42))
  end

  def test_transfer_accepts_badge_kwarg
    assert_equal(42, BazaRb::Fake.new.transfer('recipient', 1.0, 'test-payment', badge: 'pay-reward-1'))
  end

  def test_transfer_rejects_unknown_keyword
    assert_raises(ArgumentError) do
      BazaRb::Fake.new.transfer('recipient', 1.0, 'test-payment', other: 42)
    end
  end

  def test_transfer_rejects_invalid_job
    assert_equal(
      'The ID must be an Integer',
      assert_raises(RuntimeError) { BazaRb::Fake.new.transfer('recipient', 1.0, 'test-payment', job: '42') }.message
    )
  end

  def test_transfer_rejects_nil_recipient
    assert_equal(
      'The "recipient" is nil',
      assert_raises(RuntimeError) { BazaRb::Fake.new.transfer(nil, 1.0, 'test-payment') }.message
    )
  end

  def test_transfer_rejects_nil_amount
    assert_equal(
      'The "amount" is nil',
      assert_raises(RuntimeError) { BazaRb::Fake.new.transfer('recipient', nil, 'test-payment') }.message
    )
  end

  def test_transfer_rejects_non_float_amount
    assert_equal(
      'The "amount" must be Float or BigDecimal',
      assert_raises(RuntimeError) { BazaRb::Fake.new.transfer('recipient', 1, 'test-payment') }.message
    )
  end

  def test_transfer_rejects_negative_amount
    assert_equal(
      'The "amount" must be positive',
      assert_raises(RuntimeError) { BazaRb::Fake.new.transfer('recipient', -1.0, 'test-payment') }.message
    )
  end

  def test_rejects_amounts_below_payment_precision
    [0.0000001, 0.000001.prev_float, BigDecimal('0.0000001'), BigDecimal('0.000000999999999999999')].each do |amount|
      [BazaRb.new('example.com', 443, 'test-token'), BazaRb::Fake.new].each do |baza|
        assert_equal(
          'The "amount" must be positive',
          assert_raises(RuntimeError) { baza.transfer('recipient', amount, 'payment') }.message
        )
        assert_equal(
          'The "amount" must be positive',
          assert_raises(RuntimeError) { baza.fee('unknown', amount, 'payment', 42) }.message
        )
      end
    end
  end

  def test_accepts_smallest_payment_amount
    [0.000001, 0.000001.next_float, BigDecimal('0.000001')].each do |amount|
      baza = BazaRb::Fake.new
      assert_equal(42, baza.transfer('recipient', amount, 'payment'))
      assert_equal(42, baza.fee('unknown', amount, 'payment', 42))
    end
  end

  def test_transfer_rejects_nil_summary
    assert_equal(
      'The "summary" is nil',
      assert_raises(RuntimeError) { BazaRb::Fake.new.transfer('recipient', 1.0, nil) }.message
    )
  end

  def test_pays_fee
    assert_equal(42, BazaRb::Fake.new.fee('unknown', 43.0, 'for fun', 44))
  end

  def test_fee_raises_when_amount_is_nil
    assert_equal(
      'The "amount" is nil',
      assert_raises(RuntimeError) { BazaRb::Fake.new.fee('unknown', nil, 'for fun', 44) }.message
    )
  end

  def test_fee_raises_when_amount_is_not_float
    assert_equal(
      'The "amount" must be Float or BigDecimal',
      assert_raises(RuntimeError) { BazaRb::Fake.new.fee('unknown', 43, 'for fun', 44) }.message
    )
  end

  def test_fee_raises_when_amount_is_not_positive
    assert_equal(
      'The "amount" must be positive',
      assert_raises(RuntimeError) { BazaRb::Fake.new.fee('unknown', 0.0, 'for fun', 44) }.message
    )
  end

  def test_fee_raises_when_tab_is_empty
    assert_equal(
      'The "tab" may not be empty',
      assert_raises(RuntimeError) { BazaRb::Fake.new.fee('', 1.0, 'for fun', 44) }.message
    )
  end

  def test_fee_raises_when_job_is_not_positive
    assert_equal(
      'The "job" must be positive',
      assert_raises(RuntimeError) { BazaRb::Fake.new.fee('unknown', 1.0, 'test', -1) }.message
    )
  end

  def test_enter
    assert_equal('test-result', BazaRb::Fake.new.enter('test-job', 'test-badge', 'test-reason', 42) { 'test-result' })
  end

  def test_enter_accepts_dotted_badge
    called = false
    assert_equal(
      'test-result',
      BazaRb::Fake.new.enter('test-job', 'bar.v1', 'test-reason', 42) do
        called = true
        'test-result'
      end
    )
    assert(called)
  end

  def test_enter_rejects_badge_with_slash
    assert_equal(
      "The badge 'bar/v1' is not valid",
      assert_raises(RuntimeError) do
        BazaRb::Fake.new.enter(
          'test-job', 'bar/v1', 'test-reason', 42
        ) { 'ignored' }
      end.message
    )
  end

  def test_enter_rejects_nil_reason
    called = false
    assert_equal(
      'The "why" is nil',
      assert_raises(RuntimeError) { BazaRb::Fake.new.enter('job', 'badge', nil, nil) { called = true } }.message
    )
    refute(called)
  end

  def test_enter_rejects_empty_reason
    called = false
    assert_equal(
      'The reason cannot be empty',
      assert_raises(RuntimeError) { BazaRb::Fake.new.enter('job', 'badge', '', nil) { called = true } }.message
    )
    refute(called)
  end

  def test_enter_rejects_multiline_name_and_badge
    baza = BazaRb::Fake.new
    assert_equal(
      'The name "test-job\nBAD" is not valid',
      assert_raises(RuntimeError) { baza.enter("test-job\nBAD", 'test-badge', 'test-reason', 42) { 'ignored' } }.message
    )
    assert_equal(
      "The badge 'test-badge\nBAD' is not valid",
      assert_raises(RuntimeError) { baza.enter('test-job', "test-badge\nBAD", 'test-reason', 42) { 'ignored' } }.message
    )
  end

  def test_durable_lock_rejects_multiline_owner
    assert_equal(
      'The owner "test-owner\nbad value" is not valid',
      assert_raises(RuntimeError) { BazaRb::Fake.new.durable_lock(42, "test-owner\nbad value") }.message
    )
  end

  def test_nil_name_is_rejected_by_every_method
    baza = BazaRb::Fake.new
    meta = []
    [
      ['The "name" of the job is nil', proc { baza.push(nil, 'test-data', meta) }],
      ['The "pname" of the product is nil', proc { baza.lock(nil, 'test-owner') }],
      ['The "pname" of the job is nil', proc { baza.unlock(nil, 'test-owner') }],
      ['The "name" of the job is nil', proc { baza.recent(nil) }],
      ['The "pname" of the product is nil', proc { baza.name_exists?(nil) }],
      ['The "pname" is nil', proc { baza.durable_find(nil, 'remote.bin') }],
      ['The "pname" of the durable is nil', proc { baza.durable_place(nil, 'unused.bin') }],
      ['The "pname" is nil', proc { baza.enter(nil, 'test-badge', 'test-reason', 42) { 'ignored' } }]
    ].each do |message, call|
      assert_equal(message, assert_raises(RuntimeError, &call).message)
    end
  end

  def test_empty_name_is_rejected_by_every_method
    baza = BazaRb::Fake.new
    meta = []
    [
      ['The "name" of the job may not be empty', proc { baza.push('', 'test-data', meta) }],
      ['The "pname" of the product may not be empty', proc { baza.lock('', 'test-owner') }],
      ['The "pname" of the job may not be empty', proc { baza.unlock('', 'test-owner') }],
      ['The "name" of the job may not be empty', proc { baza.recent('') }],
      ['The "pname" of the product may not be empty', proc { baza.name_exists?('') }],
      ['The "pname" may not be empty', proc { baza.durable_find('', 'remote.bin') }],
      ['The "pname" of the durable may not be empty', proc { baza.durable_place('', 'unused.bin') }],
      ['The "pname" may not be empty', proc { baza.enter('', 'test-badge', 'test-reason', 42) { 'ignored' } }]
    ].each do |message, call|
      assert_equal(message, assert_raises(RuntimeError, &call).message)
    end
  end

  def test_name_too_long_is_rejected
    name = 'a' * 33
    assert_equal(
      "The name #{name.inspect} is too long",
      assert_raises(RuntimeError) { BazaRb::Fake.new.push(name, 'test-data', []) }.message
    )
  end

  def test_csrf
    assert_equal('fake-csrf-token', BazaRb::Fake.new.csrf)
  end
end
