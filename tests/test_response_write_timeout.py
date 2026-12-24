from __future__ import annotations

import http.client
import json
import socket
import time
from types import SimpleNamespace

import pytest

from pycloud_parallel.controlplane.bounded_http_server import (
    DEFAULT_KEEPALIVE_IDLE_TIMEOUT_SEC,
    DEFAULT_RESPONSE_WRITE_TIMEOUT_SEC,
    _response_write_timeout,
)
from pycloud_parallel.controlplane.http_gateway import ServiceHttpGateway, StreamingHttpResponse
from pycloud_parallel.controlplane.server import build_nodecontrol_server


@pytest.mark.parametrize('fails', [False, True])
def test_write_timeout_is_scoped_to_response(fails):
    connection = socket.socket()
    connection.settimeout(DEFAULT_KEEPALIVE_IDLE_TIMEOUT_SEC)

    @_response_write_timeout
    def send(handler):
        assert handler.connection.gettimeout() == DEFAULT_RESPONSE_WRITE_TIMEOUT_SEC
        if fails:
            raise ConnectionResetError('client disconnected')
        return 'sent'

    try:
        if fails:
            with pytest.raises(ConnectionResetError):
                send(SimpleNamespace(connection=connection))
        else:
            assert send(SimpleNamespace(connection=connection)) == 'sent'
        assert connection.gettimeout() == DEFAULT_KEEPALIVE_IDLE_TIMEOUT_SEC
    finally:
        connection.close()


@pytest.mark.parametrize('kind', ['node', 'gateway'])
@pytest.mark.parametrize('streaming', [False, True])
def test_slow_reader_receives_complete_large_response(tmp_path, kind, streaming):
    payload = b'x' * (4 * 1024 * 1024)
    state = None
    if kind == 'node':
        server, state = build_nodecontrol_server(
            '127.0.0.1:0', node_id='slow-response',
            artifact_dir=str(tmp_path / 'node'), service_http_bind='', max_workers=1)
        if streaming:
            server.app.handle_get = lambda path: StreamingHttpResponse(
                status_code=200, body_iter=[payload], content_length=len(payload))
        else:
            server.app.handle_get = lambda path: (200, {'Content-Type': 'application/octet-stream'}, payload)
    else:
        def invoke(*args):
            if streaming:
                return StreamingHttpResponse(status_code=200, body_iter=[payload], content_length=len(payload))
            return 200, {'value': payload.decode('ascii')}
        server = ServiceHttpGateway(bind='127.0.0.1:0', invoke_handler=invoke,
                                    status_handler=lambda service: (200, {}), max_workers=1)
    server.start()
    native_server = server._server
    original_process_request = native_server.process_request

    def process_request(request, address):
        request.setsockopt(socket.SOL_SOCKET, socket.SO_SNDBUF, 32768)
        return original_process_request(request, address)

    native_server.process_request = process_request
    connection = http.client.HTTPConnection(server.base_url.split('://', 1)[1], timeout=15)
    try:
        connection.connect()
        connection.sock.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 32768)
        if kind == 'node':
            connection.request('GET', '/large-response')
        else:
            connection.request('POST', '/svc/test/call/run?stream=1' if streaming else '/svc/test/call/run',
                               body=b'{}', headers={'Content-Type': 'application/json'})
        response = connection.getresponse()
        assert response.status == 200
        # Hold a full send buffer beyond the old 0.5-second timeout.
        time.sleep(DEFAULT_KEEPALIVE_IDLE_TIMEOUT_SEC + 0.35)
        received = response.read()
        if kind == 'gateway' and not streaming:
            assert json.loads(received)['value'].encode('ascii') == payload
        else:
            assert received == payload
        if kind == 'node' and not streaming:
            deadline = time.monotonic() + 2
            while native_server._active_requests and time.monotonic() < deadline:
                time.sleep(0.02)
            assert not native_server._active_requests
    finally:
        connection.close()
        server.stop()
        if state is not None:
            state.close()
