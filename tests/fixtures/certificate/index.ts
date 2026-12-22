import { execFile } from 'node:child_process'
import { mkdtemp, readFile, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { promisify } from 'node:util'

/**
 * Throwaway key and cert for TLS tests
 */
export type Certificate = {
  /**
   * PEM private key
   */
  readonly key: string

  /**
   * PEM cert to hand the server
   */
  readonly cert: string
}

/**
 * Shells out to openssl for a one day localhost cert
 */
export const createCertificate = async (): Promise<Certificate> => {
  const directory = await mkdtemp(join(tmpdir(), 'netify-'))
  const keyPath = join(directory, 'key.pem')
  const certPath = join(directory, 'cert.pem')

  try {
    await promisify(execFile)('openssl', [
      'req',
      '-x509',
      '-newkey',
      'rsa:2048',
      '-nodes',
      '-keyout',
      keyPath,
      '-out',
      certPath,
      '-days',
      '1',
      '-subj',
      '/CN=localhost',
      '-addext',
      'subjectAltName=DNS:localhost,IP:127.0.0.1',
    ])

    return {
      key: await readFile(keyPath, 'utf8'),
      cert: await readFile(certPath, 'utf8'),
    }
  } finally {
    await rm(directory, { recursive: true, force: true })
  }
}
