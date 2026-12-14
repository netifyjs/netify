import type { HandlerContext } from '../../channel/context/index.ts'
import { InboundHandlerAdapter } from '../../channel/handler/inbound/index.ts'
import { HttpHeaders } from '../../codec/http/headers/index.ts'
import { HttpContent } from '../../codec/http/message/content/index.ts'
import type { FullHttpRequest } from '../../codec/http/message/full/request/index.ts'
import { FullHttpResponse } from '../../codec/http/message/full/response/index.ts'
import { HttpMethod } from '../../codec/http/method/index.ts'
import type { ProbeReply } from '../reply/index.ts'
import type { ProbeRouter } from '../router/index.ts'

/**
 * Serves aggregated HTTP probe requests on one connection
 * @class
 */
export class ProbeHandler extends InboundHandlerAdapter<FullHttpRequest> {
  /**
   * Maximum pipelined requests queued on one connection
   */
  private static readonly maxPending: number = 16

  /**
   * Shared probe router
   */
  private readonly router: ProbeRouter

  /**
   * Serialises replies for pipelined requests on one connection, or null
   */
  private pending: Promise<void> | null

  /**
   * Count of in-flight and queued async requests on this connection
   */
  private queued: number

  /**
   * Whether this connection is closing
   */
  private closing: boolean

  /**
   * @param router shared probe router
   */
  public constructor(router: ProbeRouter) {
    super()

    this.router = router
    this.pending = null
    this.queued = 0
    this.closing = false
  }

  /**
   * Routes one decoded HTTP request and writes its response
   * @param context pipeline slot for this connection
   * @param request decoded HTTP request
   */
  public override channelRead(
    context: HandlerContext,
    request: FullHttpRequest,
  ): void {
    if (this.closing || !context.channel.isActive) return

    if (this.pending === null) {
      const routed = this.router.route(request)
      if (!(routed instanceof Promise)) {
        ProbeHandler.respond(context, request, routed)
        return
      }

      const task = routed.then((reply: ProbeReply): void => {
        ProbeHandler.respond(context, request, reply)
      })
      this.track(context, task)
      return
    }

    if (this.queued >= ProbeHandler.maxPending) {
      this.closing = true
      void context.close()
      return
    }

    const previous = this.pending
    const task = previous.then(async (): Promise<void> => {
      if (this.closing || !context.channel.isActive) return

      const reply = await this.router.route(request)
      ProbeHandler.respond(context, request, reply)
    })
    this.track(context, task)
  }

  /**
   * Closes the connection on decoder or handler failures
   * @param context pipeline slot for this connection
   */
  public override exceptionCaught(context: HandlerContext): void {
    this.closing = true
    void context.close()
  }

  /**
   * Tracks an in-flight async reply and closes the connection on failure
   * @param context pipeline slot for this connection
   * @param task promise writing the response
   */
  private track(context: HandlerContext, task: Promise<void>): void {
    this.queued += 1
    const guarded = task.catch((): void => {
      this.closing = true
      void context.close()
    })
    this.pending = guarded
    void guarded.finally((): void => {
      this.queued -= 1
      if (this.pending === guarded) this.pending = null
    })
  }

  /**
   * Encodes and flushes one HTTP probe reply
   * @param context pipeline slot for this connection
   * @param request original HTTP request
   * @param reply status, headers and body to write
   */
  private static respond(
    context: HandlerContext,
    request: FullHttpRequest,
    reply: ProbeReply,
  ): void {
    if (!context.channel.isActive) return

    const headOnly = request.method === HttpMethod.HEAD
    const length = Buffer.byteLength(reply.body, 'utf8')
    const headers = new HttpHeaders()
    headers.set('Content-Type', reply.contentType)
    headers.set('Content-Length', length)
    if (reply.allow !== null) headers.set('Allow', reply.allow)

    const response = new FullHttpResponse(
      reply.status,
      headOnly ? HttpContent.empty : reply.body,
      request.version,
      headers,
    )
    const keepAlive = request.isKeepAlive()
    response.setKeepAlive(keepAlive)
    context.writeAndFlush(response)

    if (!keepAlive) void context.close()
  }
}
