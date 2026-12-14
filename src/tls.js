import fs from 'node:fs';
import path from 'node:path';
import selfsigned from 'selfsigned';

const CERT_DIR = path.resolve('certs');
const DEFAULT_KEY = path.join(CERT_DIR, 'key.pem');
const DEFAULT_CERT = path.join(CERT_DIR, 'cert.pem');

/**
 * Returns { key, cert } for the HTTPS server.
 * Uses the configured files if given; otherwise creates (once) and reuses a
 * self-signed certificate for localhost in ./certs.
 */
export function loadTlsOptions({ sslKeyPath, sslCertPath }) {
  if (sslKeyPath && sslCertPath) {
    return { key: fs.readFileSync(sslKeyPath), cert: fs.readFileSync(sslCertPath) };
  }

  if (!fs.existsSync(DEFAULT_KEY) || !fs.existsSync(DEFAULT_CERT)) {
    const pems = selfsigned.generate([{ name: 'commonName', value: 'localhost' }], {
      days: 365,
      keySize: 2048,
      algorithm: 'sha256',
      extensions: [
        {
          name: 'subjectAltName',
          altNames: [
            { type: 2, value: 'localhost' },
            { type: 7, ip: '127.0.0.1' },
          ],
        },
      ],
    });
    fs.mkdirSync(CERT_DIR, { recursive: true });
    fs.writeFileSync(DEFAULT_KEY, pems.private);
    fs.writeFileSync(DEFAULT_CERT, pems.cert);
    console.log(`Generated self-signed dev certificate in ${CERT_DIR}`);
  }

  return { key: fs.readFileSync(DEFAULT_KEY), cert: fs.readFileSync(DEFAULT_CERT) };
}
