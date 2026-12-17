// Respect the host's JSON naming strategy, leaving trace keys and payloads untouched.
function decode(data, separator) {
  if (!separator) return data;
  const word = new RegExp(separator + '([a-z])', 'g');
  return Object.fromEntries(Object.entries(data).map(([key, value]) => [
    key.replace(word, (_, letter) => letter.toUpperCase()),
    Array.isArray(value) ? value.map(row => decode(row, separator)) :
      key === 'filter' && value ? decode(value, separator) : value
  ]));
}

function encode(data, separator) {
  if (!separator || data == null || typeof data !== 'object') return data;
  if (Array.isArray(data)) return data.map(row => encode(row, separator));
  return Object.fromEntries(Object.entries(data).map(([key, value]) => [
    key.replace(/[A-Z]/g, c => separator + c.toLowerCase()), encode(value, separator)
  ]));
}

// Public configuration contains only routing information. Credentials live in the
// returned client's closure, never in the address, persistent storage or DOM.
export async function configuration() {
  const response = await fetch('./config', {
    cache: 'no-store', credentials: 'omit', mode: 'same-origin', redirect: 'error'
  });
  if (!response.ok) throw new Error('Cannot load the admin configuration.');
  const raw = await response.json();
  const separator = raw.api_base ? '_' : raw['api-base'] ? '-' : '';
  const config = decode(raw, separator);
  if (!['BASIC', 'APPLICATION_TOKEN'].includes(config.mode)
      || !config.apiBase.startsWith('/') || new URL(config.apiBase, location.href).origin !== location.origin) {
    throw new Error('Invalid admin configuration.');
  }
  return {...config, separator};
}

function encodeBasic(username, password) {
  const bytes = new TextEncoder().encode(username + ':' + password);
  return btoa(Array.from(bytes, b => String.fromCharCode(b)).join(''));
}

export function client(config, username, secret) {
  const basic = config.mode === 'BASIC';
  const header = basic ? 'Authorization' : config.headerName;
  const prefix = basic ? 'Basic' : config.prefix;
  const value = (prefix ? prefix + ' ' : '') + (basic ? encodeBasic(username, secret) : secret.trim());
  const lifetime = new AbortController();

  async function request(path, query, body) {
    const url = new URL(config.apiBase + path, location.origin);
    for (const [key, val] of Object.entries(query)) {
      if (val != null && val !== '') url.searchParams.set(key, val);
    }
    const write = body !== undefined;
    const headers = {Accept: 'application/json', [header]: value};
    if (write) {
      headers['Content-Type'] = 'application/json';
      if (basic) headers['X-Outbox-UI'] = '1';
    }
    let response;
    try {
      response = await fetch(url, {
        referrerPolicy: 'same-origin',
        method: write ? 'POST' : 'GET', headers,
        body: write ? JSON.stringify(encode(body, config.separator)) : undefined,
        credentials: 'omit', mode: 'same-origin', redirect: 'error', cache: 'no-store',
        signal: AbortSignal.any([lifetime.signal, AbortSignal.timeout(30000)])
      });
    } catch {
      throw new Error(write && path !== '/relay/search' ? 'Outcome unknown. Refresh and verify the result before trying again.'
        : 'Request failed. Check the connection and the admin API configuration.');
    }
    const data = await response.json().catch(() => null);
    if (!response.ok) {
      const reason = {
        401: 'Authentication failed. Sign in again.',
        403: 'Access denied. Check your permissions.',
        404: path.startsWith('/relay/jobs') ? 'Job not found. It may have expired.' :
          'Event not found. It may have moved or been deleted.',
        409: path.startsWith('/relay/jobs') ? 'Job conflict. Review the current jobs before trying again.' :
          'The event has changed. Refresh and try again.'
      }[response.status];
      const message = [400, 409].includes(response.status) && typeof data?.error === 'string'
        ? data.error : reason || `Request failed (HTTP ${response.status}).`;
      throw Object.assign(new Error(message), {status: response.status});
    }
    if (!data || typeof data !== 'object') throw new Error('Expected JSON from the admin API.');
    return decode(data, config.separator);
  }

  return {
    get: (path, query = {}) => request(path, query),
    post: (path, body = {}) => request(path, {}, body),
    signal: lifetime.signal,
    close: () => lifetime.abort()
  };
}
