import { check, fail } from 'k6';
import http from 'k6/http';

export const url = (__ENV.OLLY_URL || 'http://localhost:8080').replace(/\/+$/, '');
export const socketUrl = url.replace(/^http/, 'ws');

export const number = (name, fallback) => Number(__ENV[name] || fallback);

const json = { headers: { 'Content-Type': 'application/json' } };

export function post(path, body) {
  return http.post(`${url}/api/v1/${path}`, JSON.stringify(body || {}), json);
}

export function postAsync(path, body) {
  return http.asyncRequest('POST', `${url}/api/v1/${path}`, JSON.stringify(body), json);
}

export function get(path) {
  return http.get(`${url}/api/v1/${path}`);
}

/** The answer's body. Without one, this iteration can't go on. */
export function body(response) {
  if (!check(response, { 'set up': ({ status }) => status >= 200 && status < 300 })) {
    fail(`${response.url} answered ${response.status}: ${response.body}`);
  }
  return response.json();
}
