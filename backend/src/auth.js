import { createHash, timingSafeEqual } from 'node:crypto';

function hash(value) {
  return createHash('sha256').update(value).digest();
}

function error(message, status, extra = {}) {
  return Response.json(
    { error: message },
    { status, headers: { 'Cache-Control': 'no-store', ...extra } }
  );
}

export function authorize(request, env = process.env) {
  const { DEMO_USERNAME: username, DEMO_PASSWORD: password, DEMO_ORIGIN: origin } = env;

  if (!username || username.includes(':') || !password || password.length < 24 || !origin) {
    return error('Demo access is not configured.', 503);
  }

  const token = request.headers.get('authorization')?.match(/^Basic ([A-Za-z0-9+/]+={0,2})$/i)?.[1];
  const expected = Buffer.from(username + ':' + password, 'utf8').toString('base64');

  if (!token || !timingSafeEqual(hash(token), hash(expected))) {
    return error('Sign in to access the demonstration.', 401, {
      'WWW-Authenticate': 'Basic realm="Parallel demo", charset="UTF-8"',
    });
  }

  if (!['GET', 'HEAD', 'OPTIONS'].includes(request.method) && request.headers.get('origin') !== origin) {
    return error('Request origin is not allowed.', 403);
  }

  return null;
}
