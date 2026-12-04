const assert = require('node:assert/strict');
const test = require('node:test');
const { classifySale } = require('../services/warehouse/factSyncService');

test('return invoice prefixes are classified as refunds', () => {
  assert.deepEqual(classifySale({
    invoice_no: 'RET-123',
    payment_method: 'CARD',
    payment_type: 'FULL_PAYMENT',
  }), {
    isRefund: true,
    isSettlement: false,
    isReal: false,
  });
});

test('credit refund settlements are not counted as sales', () => {
  assert.deepEqual(classifySale({
    invoice_no: 'INV-123',
    payment_method: 'CASH',
    payment_type: 'CREDIT_REFUND_SETTLEMENT',
  }), {
    isRefund: false,
    isSettlement: true,
    isReal: false,
  });
});

test('bilty charges are not counted as sales', () => {
  assert.deepEqual(classifySale({
    invoice_no: 'INV-123',
    payment_method: 'CASH',
    payment_type: 'BILTY_CHARGE',
  }), {
    isRefund: false,
    isSettlement: false,
    isReal: false,
  });
});

test('partial cash payments remain real sales', () => {
  assert.deepEqual(classifySale({
    invoice_no: 'INV-123',
    payment_method: 'CASH',
    payment_type: 'PARTIAL_PAYMENT',
  }), {
    isRefund: false,
    isSettlement: false,
    isReal: true,
  });
});
