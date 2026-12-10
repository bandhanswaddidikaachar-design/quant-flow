/**
 * Node catalog v1. Every trigger/action a graph may reference is declared here with
 * its owning Quant app, effect class and a closed parameter schema (unknown params
 * are rejected). Effect class drives the Consent Sheet Gate: anything that is not
 * explicitly `read` requires a consent grant (fail-closed).
 */
export const EFFECT = Object.freeze({ READ: 'read', WRITE: 'write', DESTRUCTIVE: 'destructive' });

const EMAIL_RE = /^[^\s@<>()[\]\\,;:"]+@[^\s@<>()[\]\\,;:"]+\.[^\s@<>()[\]\\,;:"]+$/;
// owner/name; each segment must start with an alphanumeric so `.`/`..` traversal segments are rejected.
const REPO_RE = /^[A-Za-z0-9][A-Za-z0-9_.-]{0,99}\/[A-Za-z0-9][A-Za-z0-9_.-]{0,99}$/;
const ID_RE = /^[A-Za-z0-9_.:-]{1,128}$/;

const str = (o = {}) => ({ type: 'string', maxLength: 256, ...o });
const id = (o = {}) => ({ type: 'string', pattern: ID_RE, ...o });
const int = (o = {}) => ({ type: 'integer', ...o });
const emails = (o = {}) => ({ type: 'stringArray', itemPattern: EMAIL_RE, minItems: 1, maxItems: 50, ...o });
const oneOf = (values, o = {}) => ({ type: 'string', enum: values, ...o });

const trigger = (app, params = {}) => ({ kind: 'trigger', app, effect: EFFECT.READ, params });
const action = (app, effect, params) => ({ kind: 'action', app, effect, params });

export const NODE_CATALOG = Object.freeze({
  // Core
  'core.trigger.manual': trigger('core'),
  'core.transform': action('core', EFFECT.READ, {
    pick: { type: 'stringArray', itemPattern: /^[A-Za-z0-9_.-]{1,128}$/, minItems: 1, maxItems: 64, required: true },
  }),

  // QuantMail
  'mail.trigger.received': trigger('QuantMail', { folder: str({ maxLength: 128 }) }),
  'mail.search': action('QuantMail', EFFECT.READ, {
    query: str({ required: true, maxLength: 512 }),
    limit: int({ min: 1, max: 100 }),
  }),
  'mail.send': action('QuantMail', EFFECT.WRITE, {
    to: emails({ required: true }),
    subject: str({ required: true, maxLength: 998 }),
    body: str({ required: true, maxLength: 100_000 }),
  }),
  'mail.delete': action('QuantMail', EFFECT.DESTRUCTIVE, { messageId: id({ required: true }) }),

  // QuantDrive
  'drive.trigger.file_created': trigger('QuantDrive', { folderId: id({ required: true }) }),
  'drive.read': action('QuantDrive', EFFECT.READ, { fileId: id({ required: true }) }),
  'drive.upload': action('QuantDrive', EFFECT.WRITE, {
    folderId: id({ required: true }),
    name: str({ required: true, maxLength: 255 }),
    contentRef: id({ required: true }),
  }),
  'drive.share': action('QuantDrive', EFFECT.WRITE, {
    fileId: id({ required: true }),
    principal: str({ required: true, pattern: EMAIL_RE }),
    role: oneOf(['viewer', 'editor'], { required: true }),
  }),
  'drive.delete': action('QuantDrive', EFFECT.DESTRUCTIVE, { fileId: id({ required: true }) }),

  // QuantWave
  'wave.trigger.message_posted': trigger('QuantWave', { channelId: id({ required: true }) }),
  'wave.read_channel': action('QuantWave', EFFECT.READ, {
    channelId: id({ required: true }),
    limit: int({ min: 1, max: 200 }),
  }),
  'wave.post': action('QuantWave', EFFECT.WRITE, {
    channelId: id({ required: true }),
    text: str({ required: true, maxLength: 4000 }),
  }),

  // QuantGit
  'git.trigger.push': trigger('QuantGit', {
    repo: str({ required: true, pattern: REPO_RE }),
    branch: str({ maxLength: 255 }),
  }),
  'git.read_pr': action('QuantGit', EFFECT.READ, {
    repo: str({ required: true, pattern: REPO_RE }),
    number: int({ required: true, min: 1 }),
  }),
  'git.create_issue': action('QuantGit', EFFECT.WRITE, {
    repo: str({ required: true, pattern: REPO_RE }),
    title: str({ required: true, maxLength: 256 }),
    body: str({ maxLength: 65_536 }),
  }),
  'git.merge': action('QuantGit', EFFECT.DESTRUCTIVE, {
    repo: str({ required: true, pattern: REPO_RE }),
    number: int({ required: true, min: 1 }),
    method: oneOf(['merge', 'squash', 'rebase'], { required: true }),
  }),

  // QuantPay (amounts are integer minor units, e.g. paise)
  'pay.trigger.payment_succeeded': trigger('QuantPay', { merchantId: id({ required: true }) }),
  'pay.get_balance': action('QuantPay', EFFECT.READ, { merchantId: id({ required: true }) }),
  'pay.refund': action('QuantPay', EFFECT.DESTRUCTIVE, {
    paymentId: id({ required: true }),
    amountMinor: int({ required: true, min: 1, max: 10_000_000_00 }),
    currency: oneOf(['INR'], { required: true }),
  }),
  'pay.payout': action('QuantPay', EFFECT.DESTRUCTIVE, {
    beneficiaryId: id({ required: true }),
    amountMinor: int({ required: true, min: 1, max: 10_000_000_00 }),
    currency: oneOf(['INR'], { required: true }),
  }),
});

export function getNodeSpec(type) {
  return Object.hasOwn(NODE_CATALOG, type) ? NODE_CATALOG[type] : undefined;
}

/** Fail-closed: unknown types and anything not explicitly `read` require consent. */
export function requiresConsent(type) {
  const spec = getNodeSpec(type);
  return !spec || spec.effect !== EFFECT.READ;
}

/** Returns a list of `{ code, message, param }` problems for a node's params. */
export function validateParams(type, params) {
  const spec = getNodeSpec(type);
  const errors = [];
  if (!spec) return [{ code: 'NODE_TYPE_UNKNOWN', message: `unknown node type ${JSON.stringify(type)}` }];
  if (params === undefined) params = {};
  if (params === null || typeof params !== 'object' || Array.isArray(params)) {
    return [{ code: 'PARAM_TYPE', message: 'params must be an object' }];
  }
  for (const key of Object.keys(params)) {
    if (!Object.hasOwn(spec.params, key)) errors.push({ code: 'PARAM_UNKNOWN', param: key, message: `unknown param ${key}` });
  }
  for (const [key, rule] of Object.entries(spec.params)) {
    const value = params[key];
    if (value === undefined) {
      if (rule.required) errors.push({ code: 'PARAM_REQUIRED', param: key, message: `missing required param ${key}` });
      continue;
    }
    const problem = checkValue(rule, value);
    if (problem) errors.push({ code: problem.code, param: key, message: `${key}: ${problem.message}` });
  }
  return errors;
}

function checkValue(rule, value) {
  switch (rule.type) {
    case 'string':
      if (typeof value !== 'string') return { code: 'PARAM_TYPE', message: 'expected string' };
      if (rule.required && value.length === 0) return { code: 'PARAM_CONSTRAINT', message: 'must not be empty' };
      if (rule.maxLength !== undefined && value.length > rule.maxLength) return { code: 'PARAM_CONSTRAINT', message: `longer than ${rule.maxLength}` };
      if (rule.pattern && !rule.pattern.test(value)) return { code: 'PARAM_CONSTRAINT', message: 'invalid format' };
      if (rule.enum && !rule.enum.includes(value)) return { code: 'PARAM_CONSTRAINT', message: `must be one of ${rule.enum.join('|')}` };
      return null;
    case 'integer':
      if (!Number.isSafeInteger(value)) return { code: 'PARAM_TYPE', message: 'expected integer' };
      if (rule.min !== undefined && value < rule.min) return { code: 'PARAM_CONSTRAINT', message: `below ${rule.min}` };
      if (rule.max !== undefined && value > rule.max) return { code: 'PARAM_CONSTRAINT', message: `above ${rule.max}` };
      return null;
    case 'stringArray':
      if (!Array.isArray(value) || value.some((v) => typeof v !== 'string')) return { code: 'PARAM_TYPE', message: 'expected string[]' };
      if (rule.minItems !== undefined && value.length < rule.minItems) return { code: 'PARAM_CONSTRAINT', message: `needs ≥${rule.minItems} items` };
      if (rule.maxItems !== undefined && value.length > rule.maxItems) return { code: 'PARAM_CONSTRAINT', message: `allows ≤${rule.maxItems} items` };
      if (rule.itemPattern && value.some((v) => !rule.itemPattern.test(v))) return { code: 'PARAM_CONSTRAINT', message: 'item has invalid format' };
      return null;
    default:
      return { code: 'PARAM_TYPE', message: `unsupported rule type ${rule.type}` };
  }
}
