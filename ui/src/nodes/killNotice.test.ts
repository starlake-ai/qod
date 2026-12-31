import { describe, expect, it } from 'vitest';
import { killNotice } from './killNotice';

describe('killNotice', () => {
  it('says that a committing statement can no longer be stopped', () => {
    expect(killNotice('committing')).toBe(
      'The statement is committing and can no longer be stopped. Its rows are kept if the commit succeeds.');
  });
  it('says that a statement had completed before the kill', () => {
    expect(killNotice('already-completed')).toBe(
      'Statement had already completed before the kill reached it.');
  });
  it('says nothing of an accepted kill, nor of a status it does not know', () => {
    expect(killNotice('accepted')).toBeNull();
    expect(killNotice('something-else')).toBeNull();
  });
});
