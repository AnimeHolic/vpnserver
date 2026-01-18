// Cloudflare Worker - VLESS WebSocket Proxy Server
// Copy this entire file to your Cloudflare Workers dashboard
// Environment Variables Required: UUID, WS_PATH

export default {
  async fetch(request, env) {
    const url = new URL(request.url);
    const upgradeHeader = request.headers.get('Upgrade');
    
    // Health check endpoint
    if (url.pathname === '/' && request.method === 'GET') {
      return new Response('OK', {
        status: 200,
        headers: { 'Content-Type': 'text/plain' }
      });
    }
    
    // Get configuration from environment variables
    const userUUID = env.UUID || '';
    const wsPath = env.WS_PATH || '/connect';
    
    // Validate UUID is configured
    if (!userUUID) {
      return new Response('Server configuration error', { status: 500 });
    }
    
    // Check if this is a WebSocket upgrade request to the correct path
    if (url.pathname === wsPath && upgradeHeader === 'websocket') {
      return handleVLESSWebSocket(request, userUUID);
    }
    
    // Return 404 for all other requests
    return new Response('Not Found', { status: 404 });
  }
};

async function handleVLESSWebSocket(request, userUUID) {
  const [client, server] = Object.values(new WebSocketPair());
  
  server.accept();
  
  let authenticated = false;
  let remoteSocket = null;
  let remoteWriter = null;
  let headerProcessed = false;
  
  server.addEventListener('message', async (event) => {
    try {
      const data = event.data;
      
      if (!headerProcessed) {
        // Process VLESS header from first message
        const vlessHeader = parseVLESSHeader(data, userUUID);
        
        if (!vlessHeader.valid) {
          console.log('VLESS authentication failed');
          server.close(1008, 'Authentication failed');
          return;
        }
        
        authenticated = true;
        headerProcessed = true;
        
        // Send VLESS response header
        const responseHeader = new Uint8Array([vlessHeader.version, 0]);
        server.send(responseHeader);
        
        // Connect to target
        const targetAddress = vlessHeader.address;
        const targetPort = vlessHeader.port;
        
        try {
          remoteSocket = connect({
            hostname: targetAddress,
            port: targetPort
          });
          
          remoteWriter = remoteSocket.writable.getWriter();
          
          // If there's remaining data after the header, send it
          if (vlessHeader.rawDataIndex < data.byteLength) {
            const remainingData = data.slice(vlessHeader.rawDataIndex);
            await remoteWriter.write(new Uint8Array(remainingData));
          }
          
          // Pipe remote response back to WebSocket
          pipeRemoteToWebSocket(remoteSocket.readable, server);
          
        } catch (err) {
          console.log('Failed to connect to target:', err.message);
          server.close(1011, 'Failed to connect to target');
          return;
        }
        
      } else if (authenticated && remoteWriter) {
        // Forward data to remote target
        await remoteWriter.write(new Uint8Array(data));
      }
      
    } catch (err) {
      console.log('WebSocket message error:', err.message);
      server.close(1011, 'Internal error');
    }
  });
  
  server.addEventListener('close', async () => {
    if (remoteWriter) {
      try {
        await remoteWriter.close();
      } catch (e) {}
    }
  });
  
  server.addEventListener('error', (err) => {
    console.log('WebSocket error:', err.message);
  });
  
  return new Response(null, {
    status: 101,
    webSocket: client
  });
}

function parseVLESSHeader(buffer, expectedUUID) {
  const view = new DataView(buffer);
  
  if (buffer.byteLength < 24) {
    return { valid: false };
  }
  
  const version = view.getUint8(0);
  
  // Extract UUID (bytes 1-16)
  const uuidBytes = new Uint8Array(buffer.slice(1, 17));
  const receivedUUID = formatUUID(uuidBytes);
  
  // Validate UUID
  if (receivedUUID.toLowerCase() !== expectedUUID.toLowerCase()) {
    return { valid: false };
  }
  
  // Addon data length (byte 17)
  const addonDataLength = view.getUint8(17);
  
  // Skip addon data
  let offset = 18 + addonDataLength;
  
  // Command (byte after addon)
  const command = view.getUint8(offset);
  offset++;
  
  // Only support TCP (command = 1)
  if (command !== 1) {
    return { valid: false };
  }
  
  // Target port (2 bytes, big endian)
  const port = view.getUint16(offset);
  offset += 2;
  
  // Address type
  const addressType = view.getUint8(offset);
  offset++;
  
  let address = '';
  
  switch (addressType) {
    case 1: // IPv4
      address = `${view.getUint8(offset)}.${view.getUint8(offset + 1)}.${view.getUint8(offset + 2)}.${view.getUint8(offset + 3)}`;
      offset += 4;
      break;
      
    case 2: // Domain
      const domainLength = view.getUint8(offset);
      offset++;
      const domainBytes = new Uint8Array(buffer.slice(offset, offset + domainLength));
      address = new TextDecoder().decode(domainBytes);
      offset += domainLength;
      break;
      
    case 3: // IPv6
      const ipv6Parts = [];
      for (let i = 0; i < 8; i++) {
        ipv6Parts.push(view.getUint16(offset + i * 2).toString(16));
      }
      address = ipv6Parts.join(':');
      offset += 16;
      break;
      
    default:
      return { valid: false };
  }
  
  return {
    valid: true,
    version: version,
    address: address,
    port: port,
    rawDataIndex: offset,
    command: command
  };
}

function formatUUID(bytes) {
  const hex = Array.from(bytes).map(b => b.toString(16).padStart(2, '0')).join('');
  return `${hex.slice(0, 8)}-${hex.slice(8, 12)}-${hex.slice(12, 16)}-${hex.slice(16, 20)}-${hex.slice(20, 32)}`;
}

async function pipeRemoteToWebSocket(readable, webSocket) {
  const reader = readable.getReader();
  
  try {
    while (true) {
      const { done, value } = await reader.read();
      
      if (done) {
        break;
      }
      
      if (webSocket.readyState === WebSocket.OPEN) {
        webSocket.send(value);
      } else {
        break;
      }
    }
  } catch (err) {
    console.log('Pipe error:', err.message);
  } finally {
    reader.releaseLock();
  }
}
