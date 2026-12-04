// Unless explicitly stated otherwise all files in this repository are licensed under the Apache-2 License.
// Copyright 2026 Datadog, Inc.
const http = require('node:http');
http.createServer((request, response) => {
  const path = new URL(request.url, 'http://localhost').pathname;
  const healthy = path === '/health' || /^\/marker\/[a-zA-Z0-9-]+$/.test(path);
  response.writeHead(healthy ? 200 : 404, {'Content-Type': 'text/plain', 'Cache-Control': 'no-store'});
  response.end(`${path}\n`);
}).listen(Number(process.env.PORT || 8080), '0.0.0.0');
