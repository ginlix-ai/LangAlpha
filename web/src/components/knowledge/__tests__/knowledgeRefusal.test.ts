import i18n from 'i18next';
import { describe, expect, it } from 'vitest';
import { knowledgeRefusal, sharedRuleWords } from '../knowledgeRefusal';

const t = i18n.t.bind(i18n);
const refused = (status: number, detail: Record<string, unknown>) => ({ response: { status, data: { detail } } });

describe('knowledgeRefusal', () => {
  it.each([
    ['a 409 not_ready', refused(409, { type: 'not_ready' }), /no finished reply yet/],
    ['a workspace that keeps its work in', refused(403, { type: 'share_out_none' }), /keeps its work inside it/],
    ['a workspace where only managers publish', refused(403, { type: 'share_out_managers_only' }), /Only a manager of this conversation's workspace/],
    ['the organization\'s rule', refused(403, { type: 'policy_denied', rule: 'org_library.publish', set_by: 'organization' }), /Your organization doesn't let you/],
    ['the deployment\'s rule', refused(403, { type: 'policy_denied', rule: 'org_library.publish', set_by: 'deployment' }), /This deployment doesn't let you/],
    ['a forbidden base', refused(403, { type: 'forbidden' }), /can't publish to this knowledge base/],
    ['a source that moved', refused(409, { type: 'source_moved' }), /moved or been replaced/],
    ['a source that moved, with where it is now', refused(409, { type: 'source_moved', current_path: 'notes/new.md' }), /moved to notes\/new\.md/],
    ['a name taken', refused(409, { type: 'exists' }), /already has an entry by this name/],
    ['too large', refused(413, { type: 'too_large' }), /too large to publish/],
    ['a full base', refused(507, { type: 'over_quota' }), /is full/],
    ['a name it cannot hold', refused(422, { type: 'invalid_path' }), /can't hold an entry by this name/],
    ['a 403', { response: { status: 403, data: { detail: 'nope' } } }, /can't publish to this knowledge base/],
    ['a 404', { response: { status: 404 } }, /no longer there/],
    ['an unknown failure', new Error('boom'), /Couldn't publish it/],
  ])('says why a publish was refused: %s', (_name, err, words) => {
    expect(knowledgeRefusal(err, t, false)).toMatch(words);
  });

  it('says only its publisher or a manager may update an entry', () => {
    expect(knowledgeRefusal(refused(403, { type: 'forbidden' }), t, true)).toMatch(/Only whoever published this entry/);
  });
});

describe('sharedRuleWords', () => {
  it('says what each rule of a shared workspace holds back', () => {
    expect(sharedRuleWords(t, 'none')).toMatch(/keeps its work inside it/);
    expect(sharedRuleWords(t, 'managers')).toMatch(/Only a manager/);
  });
});
