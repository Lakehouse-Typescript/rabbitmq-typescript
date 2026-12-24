/** Replies that may wait for the disk before the connection stops reading more input. */
const MAX_WAITING_REPLIES = 2_048;

/**
 * Sends the replies that confirm published messages. Each reply waits until its message is
 * on disk, and replies leave in the order they were added. The connection keeps reading
 * meanwhile, so many messages can share one disk sync.
 */
export class OrderedReplies {
  private tail: Promise<void> = Promise.resolve();
  private waiting = 0;

  constructor(private readonly onError: (error: unknown) => void) {}

  /**
   * Adds a reply. `persisted` is undefined when there is nothing to wait for. The reply
   * receives the error when the message could not be stored, and otherwise what `persisted` gave.
   */
  async send<Result>(
    persisted: Promise<Result> | undefined,
    reply: (failure?: Error, result?: Result) => Promise<void>,
  ): Promise<void> {
    if (persisted === undefined && this.waiting === 0) {
      await reply();
      return;
    }
    this.waiting += 1;
    // A failure is handled when the reply has its turn, which may be some time after it happened.
    persisted?.catch(() => undefined);
    this.tail = this.tail
      .then(async () => {
        let result: Result | undefined;
        try {
          result = await persisted;
        } catch (error) {
          await reply(error instanceof Error ? error : new Error(String(error)));
          return;
        }
        await reply(undefined, result);
      })
      .catch(this.onError)
      .finally(() => {
        this.waiting -= 1;
      });
    if (this.waiting >= MAX_WAITING_REPLIES) await this.tail;
  }

  /** Resolves when every reply added so far has been sent. */
  async drain(): Promise<void> {
    if (this.waiting > 0) await this.tail;
  }
}
