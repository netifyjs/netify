import { once } from 'node:events'
import { type IncomingMessage, request } from 'node:http'

/**
 * Asks for a WebSocket and gives back the status it was refused with
 * @param url where to ask
 */
export const refusal = async (url: string): Promise<number> => {
  const asked = request(url, {
    headers: {
      upgrade: 'websocket',
      connection: 'upgrade',
      'sec-websocket-key': 'dGhlIHNhbXBsZSBub25jZQ==',
      'sec-websocket-version': '13',
    },
  })
  asked.end()
  const [response] = (await once(asked, 'response')) as [IncomingMessage]
  response.resume()
  return response.statusCode ?? 0
}
