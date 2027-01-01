import { describe, it, expect } from 'vitest';
import i18n from '@/i18n';
import {
  serverNameError,
  validateMcpServer,
  remoteUrlProblem,
  secretValueProblem,
  collectVaultRefs,
  refsOnlyValue,
  DESCRIPTION_MAX,
  INSTRUCTION_MAX,
} from '../mcpSchemas';

// Mirror of the backend validator test matrix in
// src/server/models/mcp_server.py (command shape, URL policy incl.
// 169.254.169.254, vault-ref vs bare ${VAR}, length caps). Neutral
// placeholder names throughout.

function stdio(overrides: Record<string, unknown> = {}) {
  return { name: 'my_server', transport: 'stdio', command: 'npx', args: [], env: {}, ...overrides };
}
function http(overrides: Record<string, unknown> = {}) {
  return { name: 'remote_server', transport: 'http', url: 'https://example.com/mcp', headers: {}, ...overrides };
}

describe('mcpSchemas — name shape', () => {
  it('accepts a valid identifier name', () => {
    expect(validateMcpServer(stdio({ name: 'valid_name_1' })).ok).toBe(true);
  });

  it.each([
    ['1leading_digit', '1bad'],
    ['hyphen', 'has-hyphen'],
    ['dot', 'has.dot'],
    ['empty', ''],
    ['too long', 'a'.repeat(65)],
  ])('rejects invalid name (%s)', (_label, name) => {
    expect(validateMcpServer(stdio({ name })).ok).toBe(false);
  });

  // The name becomes a Python module in the sandbox, so the shape rule alone
  // admits names that cannot hold that role. Same matrix as the backend.
  it.each([
    ['mcp_client', 'runtimeModule'],
    ['__init__', 'dunder'],
    ['__private', 'dunder'],
    ['class', 'keyword'],
    ['None', 'keyword'],
    ['await', 'keyword'],
  ])('rejects %s, which the sandbox reserves, and says why', (name, reason) => {
    expect(serverNameError(name)).toBe(reason);
    const result = validateMcpServer(stdio({ name }));
    expect(result.ok).toBe(false);
    if (result.ok) return;
    expect(result.errors).toHaveLength(1);
    expect(result.errors[0]).toMatchObject({ path: 'name' });
  });

  it.each(['match', 'type', 'case', '_', 'class_server', 'mcp_client_v2', '_private', 'Type'])(
    'accepts %s, a soft keyword or a name that only resembles a reserved one',
    (name) => {
      expect(validateMcpServer(stdio({ name })).ok).toBe(true);
    },
  );

  it('keeps a reserved name the edited row is already saved under', () => {
    // The backend checks reserved names only where a name is introduced, so an
    // edit of a row saved before its name was reserved has to stay savable.
    expect(validateMcpServer(stdio({ name: 'class' }), { keepName: 'class' }).ok).toBe(true);
    expect(validateMcpServer(stdio({ name: 'class' }), { keepName: 'other' }).ok).toBe(false);
  });

  it('reports a malformed name once, with the shape message', () => {
    expect(serverNameError('__has-dash')).toBe('shape');
    const result = validateMcpServer(stdio({ name: '__has-dash' }));
    expect(result.ok).toBe(false);
    if (result.ok) return;
    expect(result.errors.map((e) => e.key)).toEqual([
      'mcp:modal.nameShape',
    ]);
  });
});

describe('mcpSchemas — command shape', () => {
  // Published MCP servers are launched every one of these ways, and the schema
  // filters none of them out: running what the user asked for in their own
  // sandbox beats making most of the ecosystem uninstallable.
  it.each([
    'npx',
    'uvx',
    'uv',
    'python3',
    'node',
    'docker',
    'deno',
    'bun',
    'go',
    'java',
    '/usr/local/bin/my-server',
    './server',
  ])('accepts command %s', (command) => {
    expect(validateMcpServer(stdio({ command })).ok).toBe(true);
  });

  it.each([['empty', ''], ['blank', '   ']])('rejects %s command', (_label, command) => {
    expect(validateMcpServer(stdio({ command })).ok).toBe(false);
  });
});

describe('mcpSchemas — URL policy', () => {
  it('accepts a plain https url', () => {
    expect(remoteUrlProblem('https://api.example.com/mcp')).toBeNull();
    expect(validateMcpServer(http({ url: 'https://api.example.com/mcp' })).ok).toBe(true);
  });

  it.each([
    ['OData batch path', 'https://api.example.com/$batch'],
    ['OData query options', "https://api.example.com/odata?$filter=status%20eq%20'active'&$top=100"],
  ])('accepts bare $$word URL conventions — %s', (_label, url) => {
    expect(remoteUrlProblem(url)).toBeNull();
  });

  it.each([
    ['brace env placeholder', 'https://api.example.com/${VAR}/mcp'],
    ['unclosed brace form', 'https://api.example.com/${vault:TOK'],
  ])('rejects brace placeholder forms — %s', (_label, url) => {
    expect(remoteUrlProblem(url)).not.toBeNull();
  });

  it.each([
    ['http scheme', 'http://example.com'],
    ['userinfo creds', 'https://user:pass@example.com'],
    ['localhost', 'https://localhost/mcp'],
    ['*.local', 'https://printer.local/mcp'],
    ['*.internal', 'https://svc.internal/mcp'],
    ['*.localhost', 'https://app.localhost/mcp'],
    ['loopback ip', 'https://127.0.0.1/mcp'],
    ['private 10.x', 'https://10.0.0.5/mcp'],
    ['private 192.168', 'https://192.168.1.1/mcp'],
    ['private 172.16', 'https://172.16.0.1/mcp'],
    ['link-local metadata', 'https://169.254.169.254/latest/meta-data'],
    ['unspecified', 'https://0.0.0.0/mcp'],
    ['decimal-int loopback', 'https://2130706433/mcp'],
    ['hex loopback', 'https://0x7f000001/mcp'],
    ['octal-octet loopback', 'https://0177.0.0.1/mcp'],
    ['short-dotted loopback', 'https://127.1/mcp'],
    ['decimal-int metadata', 'https://2852039166/mcp'],
    ['ipv6 loopback', 'https://[::1]/mcp'],
    ['ipv4-mapped loopback', 'https://[::ffff:127.0.0.1]/mcp'],
    ['ipv4-mapped metadata', 'https://[::ffff:169.254.169.254]/'],
    ['ipv4-mapped private, in hex', 'https://[::ffff:a00:5]/mcp'],
    ['vault smuggle', 'https://example.com/${vault:TOKEN}'],
  ])('rejects %s', (_label, url) => {
    expect(remoteUrlProblem(url)).not.toBeNull();
    expect(validateMcpServer(http({ url })).ok).toBe(false);
  });

  it('accepts an ipv4-mapped public address', () => {
    expect(remoteUrlProblem('https://[::ffff:8.8.8.8]/mcp')).toBeNull();
  });

  it('rejects the GCP/AWS metadata IP specifically (169.254.169.254)', () => {
    expect(remoteUrlProblem('https://169.254.169.254/')).toBe('local');
  });
});

describe('mcpSchemas — secret value policy (vault-ref vs bare $VAR)', () => {
  it('accepts a full ${vault:NAME} reference', () => {
    expect(secretValueProblem('${vault:MY_TOKEN}')).toBeNull();
  });

  it('accepts a clean literal', () => {
    expect(secretValueProblem('plain-literal-123')).toBeNull();
    expect(secretValueProblem('')).toBeNull();
  });

  it('rejects two spellings of one header name', () => {
    const result = validateMcpServer(
      http({ headers: { Authorization: 'Bearer a', authorization: 'Bearer b' } }),
    );
    expect(result.ok).toBe(false);
    if (!result.ok) expect(result.errors.map((e) => e.key)).toContain('mcp:modal.duplicateHeader');
  });

  it('keeps env names case-sensitive', () => {
    const result = validateMcpServer(
      stdio({ env: { Token: 'a', token: 'b' } }),
    );
    expect(result.ok).toBe(true);
  });

  it('accepts a ref embedded in a literal, the shape an auth header takes', () => {
    expect(secretValueProblem('Bearer ${vault:TOKEN}')).toBeNull();
    expect(secretValueProblem('use ${vault:X} here')).toBeNull();
  });

  it.each([
    ['bare braced env', '${MY_TOKEN}'],
    ['bare dollar env', '$MY_TOKEN'],
    ['embedded bare env', 'prefix-${SECRET}-suffix'],
    ['malformed vault ref', '${vault:bad'],
    ['malformed ref beside a good one', '${vault:A} ${vault:'],
  ])('rejects %s', (_label, value) => {
    expect(secretValueProblem(value)).not.toBeNull();
  });

  it('rejects an env map with a bare host-env value', () => {
    expect(validateMcpServer(stdio({ env: { API_KEY: '${HOST_VAR}' } })).ok).toBe(false);
  });

  it('accepts an env map with a vault ref', () => {
    expect(validateMcpServer(stdio({ env: { API_KEY: '${vault:API_KEY}' } })).ok).toBe(true);
  });

  it('rejects an invalid env key name', () => {
    expect(validateMcpServer(stdio({ env: { '1bad key': 'literal' } })).ok).toBe(false);
  });
});

// A sign-in that saves a server keeps its body in session storage until it
// comes back. A value with a ref in it was kept whole, so a key typed beside
// the ref (`sk-live ${vault:X}`) went into storage with it.
describe('mcpSchemas — refsOnlyValue', () => {
  it.each([
    ['sk-live ${vault:X}'],
    ['abc123${vault:'],
    ['sk-live-abc123'],
    ['Bearer sk-live${vault:X}'],
  ])('drops %s, which holds more than refs', (value) => {
    expect(refsOnlyValue(value)).toBe('');
  });

  it.each([['${vault:T}'], ['Bearer ${vault:T}'], ['basic ${vault:T}'], ['${vault:A}${vault:B}']])(
    'keeps %s, which names stored keys and nothing else',
    (value) => {
      expect(refsOnlyValue(value)).toBe(value);
    },
  );
});

describe('mcpSchemas — stdio args policy (vault refs vs host-env placeholders)', () => {
  // Embedded `${vault:NAME}` refs are legal in args (bulk import writes
  // `--flag=${vault:NAME}`); a malformed vault ref or a bare host-env
  // placeholder is rejected — mirroring env/header value policy.
  it.each([
    ['embedded vault ref', '--flag=${vault:TOKEN}'],
    ['standalone vault ref', '${vault:TOKEN}'],
    ['plain literal flag', '--verbose'],
    ['plain literal value', 'package-name'],
    ['empty string', ''],
    ['non-identifier dollar ($100)', '$100'],
    ['bare dollar before digit', '--cost=$50'],
  ])('accepts %s', (_label, arg) => {
    expect(secretValueProblem(arg)).toBeNull();
    expect(validateMcpServer(stdio({ args: [arg] })).ok).toBe(true);
  });

  it.each([
    ['braced host-env', '${HOME}'],
    ['dollar host-env', '$HOME'],
    ['embedded host-env', '--dir=${HOME}/x'],
  ])('rejects host-env placeholder %s', (_label, arg) => {
    expect(secretValueProblem(arg)).toBe('mcp:modal.hostVariable');
    expect(validateMcpServer(stdio({ args: [arg] })).ok).toBe(false);
  });

  it.each([
    ['unterminated vault ref', '--x=${vault:bad'],
    ['bare malformed vault', '${vault:'],
  ])('rejects malformed vault ref %s', (_label, arg) => {
    expect(secretValueProblem(arg)).toBe('mcp:modal.secretRefMalformed');
    expect(validateMcpServer(stdio({ args: [arg] })).ok).toBe(false);
  });

  it('validates every arg in the list (rejects when any one is bad)', () => {
    expect(validateMcpServer(stdio({ args: ['-y', 'pkg', '--token=${vault:T}'] })).ok).toBe(true);
    expect(validateMcpServer(stdio({ args: ['-y', '${HOME}'] })).ok).toBe(false);
  });
});

describe('mcpSchemas — transport/field coherence', () => {
  it('rejects stdio without a command', () => {
    expect(validateMcpServer({ name: 'x', transport: 'stdio', args: [], env: {} }).ok).toBe(false);
  });

  it('rejects http with an invalid url', () => {
    expect(validateMcpServer(http({ url: 'not-a-url' })).ok).toBe(false);
  });

  it('accepts sse with a valid https url', () => {
    expect(validateMcpServer({ name: 'sse_server', transport: 'sse', url: 'https://example.com/sse', headers: {} }).ok).toBe(true);
  });
});

describe('mcpSchemas — length caps', () => {
  it('accepts description at the cap', () => {
    expect(validateMcpServer(stdio({ description: 'a'.repeat(DESCRIPTION_MAX) })).ok).toBe(true);
  });

  it('rejects description over the cap', () => {
    expect(validateMcpServer(stdio({ description: 'a'.repeat(DESCRIPTION_MAX + 1) })).ok).toBe(false);
  });

  it('accepts instruction at the cap', () => {
    expect(validateMcpServer(stdio({ instruction: 'a'.repeat(INSTRUCTION_MAX) })).ok).toBe(true);
  });

  it('rejects instruction over the cap', () => {
    expect(validateMcpServer(stdio({ instruction: 'a'.repeat(INSTRUCTION_MAX + 1) })).ok).toBe(false);
  });
});

// Every refusal is a copy key the form passes to `t`, so one left without words
// would show as a bare key, or as zod's own English.
describe('mcpSchemas: what a refusal says', () => {
  it('names the cap and the entry, and has words in both languages', () => {
    const checked = [
      stdio({
        command: ' ',
        description: 'a'.repeat(DESCRIPTION_MAX + 1),
        args: ['ok', 3],
        env: { 'a b': '$HOME', T: '${vault:' },
      }),
      stdio({ name: 'a-b', command: 'x'.repeat(257) }),
      stdio({ name: 'class' }),
      http({ url: '', headers: { 'a b': 'v', A: '1', a: '2' } }),
    ].flatMap((input) => {
      const result = validateMcpServer(input);
      return result.ok ? [] : result.errors;
    });
    expect(checked).toContainEqual(
      expect.objectContaining({ path: 'description', key: 'mcp:modal.textTooLong', values: expect.objectContaining({ max: DESCRIPTION_MAX }) }),
    );
    expect(checked).toContainEqual(expect.objectContaining({ path: 'args.1', key: 'mcp:modal.invalidValue' }));
    for (const lng of ['en-US', 'zh-CN']) {
      for (const { key, values } of checked) {
        expect(i18n.exists(key, { lng }), `${lng} ${key}`).toBe(true);
        expect(i18n.t(key, { lng, ...values })).not.toMatch(/\{\{|undefined/);
      }
    }
    expect(i18n.t('mcp:modal.envKeyInvalid', { lng: 'en-US', name: 'a b' })).toContain('"a b"');
  });
});

describe('mcpSchemas: an http address', () => {
  it.each([
    ['http://example.com/mcp', 'scheme'],
    ['http://localhost:3000/mcp', 'local'],
    ['http://user:pw@example.com/', 'userinfo'],
    ['ftp://example.com/', 'scheme'],
    ['ht\ttp://example.com/', 'scheme'],
  ])('says what still blocks %s once https is used', (url, problem) => {
    expect(remoteUrlProblem(url)).toBe(problem);
  });
});

describe('mcpSchemas — discovery_uses_secrets', () => {
  it('is optional (validates when omitted)', () => {
    expect(validateMcpServer(stdio()).ok).toBe(true);
    expect(validateMcpServer(http()).ok).toBe(true);
  });

  it('accepts an explicit boolean on every transport', () => {
    expect(validateMcpServer(stdio({ discovery_uses_secrets: true })).ok).toBe(true);
    expect(validateMcpServer(http({ discovery_uses_secrets: true })).ok).toBe(true);
    expect(
      validateMcpServer({
        name: 'sse_server',
        transport: 'sse',
        url: 'https://example.com/sse',
        headers: {},
        discovery_uses_secrets: false,
      }).ok,
    ).toBe(true);
  });

  it('rejects a non-boolean value', () => {
    expect(validateMcpServer(stdio({ discovery_uses_secrets: 'yes' })).ok).toBe(false);
  });
});

describe('mcpSchemas — collectVaultRefs', () => {
  it('returns sorted, de-duplicated vault names from a value map', () => {
    expect(
      collectVaultRefs({ A: '${vault:TOKEN_B}', B: '${vault:TOKEN_A}', C: '${vault:TOKEN_A}', D: 'literal' }),
    ).toEqual(['TOKEN_A', 'TOKEN_B']);
  });

  it('returns empty for no refs', () => {
    expect(collectVaultRefs({ A: 'literal', B: '' })).toEqual([]);
    expect(collectVaultRefs(undefined)).toEqual([]);
  });
});
