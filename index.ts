import {Hono} from 'hono';
import Redis from 'ioredis';
import {loadString} from "nbb";
import {SSEStreamingApi, streamSSE} from "hono/streaming";
import {z} from "zod";

const redis = new Redis({
    retryStrategy: (times) => {
        const $times = times % 20
        return ($times === 0 ? 1 : $times) * 3000;
    },
    host: process.env.REDIS_HOST || '127.0.0.1',
    port: parseInt(process.env.REDIS_PORT || '6379'),
    password: process.env.REDIS_PASSWORD || undefined
});

const locks = new Map<string, boolean>();

const arr2map = await loadString(`#(->> % (apply array-map) clj->js)`)

const app = new Hono();

// app.use("*", async (ctx,next) => {
//     if (false) {
//         return ctx.text("UnAuthorized", 401)
//     }
//
//     if (false) {
//         return ctx.text("", 403)
//     }
//
//     return await next();
// })

const SSERequestScheme = z.object({
    times: z.coerce.number().int().min(1).optional(),
    sleep: z.coerce.number().int().min(1000).max(18000).default(3000),
    count: z.coerce.number().int().min(1).max(100).default(1),
    block: z.coerce.number().int().min(0).max(3600000).default(300000),
    pending: z.coerce.number().min(0).default(-1),
})


app.get("/sse/:stream/:group/:consumer", async (ctx) => {
    const result = await SSERequestScheme.safeParseAsync(Object.fromEntries(new URL(ctx.req.url).searchParams));

    if (!result.success) {
        return ctx.text("Bad Request", 400)
    }

    const {times, sleep, block, count, pending} = result.data;

    const {stream, group, consumer} = ctx.req.param();

    const lock = `${stream}:${group}:${consumer}`;

    if (locks.has(lock)) {
        return ctx.text('Consumer instance already running.', 409);
    }

    {
        const type = await redis.type(`${stream}`)
        if ('stream' !== type) {
            return ctx.text("Stream not Found", 404)
        }
    }

    {
        const groupInfos = await redis.xinfo("GROUPS", "test") as any[];

        const info = groupInfos.map(arr2map).find((info: any) => info?.['name'] === group)

        if (!info) {
            return ctx.text("Group not Found", 404)
        }

    }

    if (locks.has(lock)) {
        return ctx.text('Consumer instance already running.', 409);
    }

    locks.set(lock, true)

    const destroy = async (streaming: SSEStreamingApi) => {
        if (!streaming.aborted) {
            streaming.abort()
        }

        if (!streaming.closed) {
            await streaming.close();
        }

        locks.delete(lock);
    }

    return streamSSE(ctx, async (streaming) => {
        try {
            let temp = 0;
            while (!times || temp < times) {
                if (streaming.aborted || streaming.closed) {
                    break
                }

                const messages = await redis.xreadgroup("GROUP", group, consumer, "COUNT", count, "BLOCK", block, "STREAMS", stream, pending === -1 ? ">" : `${pending}`)

                if (!messages || messages.length === 0) {
                    continue;
                }

                for (let index in messages) {
                    const [_, [[id, data]]]: any = messages[index];

                    const message = {
                        id: id,
                        event: 'read',
                        data: JSON.stringify({write_sse_time: Date.now(), ...arr2map(data)}),
                        retry: 5000
                    }

                    console.log(message)

                    await streaming.writeSSE(message)

                    temp++

                    if (!times || temp < times) {
                        await streaming.sleep(sleep)
                    }
                }
            }
            await destroy(streaming)
        } catch (e) {
            await destroy(streaming);
            throw e
        }

    }, async (error, streaming) => {

        console.log(error)

        await destroy(streaming)
    })
})

app.get("/ack/:stream/:group/:id", async (ctx) => {
    const {stream, group, id} = ctx.req.param();

    console.log(`xack: ${stream} ${group} ${id}`)

    const result = await redis.xack(stream, group, id)
    return ctx.text(String(result))
})

app.get("/", async (ctx) => {
    return ctx.json({
        consumers: locks.keys().toArray()
    })
})

app.post("/debug", async (ctx) => {
    const data = await ctx.req.text();

    console.log(`debug: ${data}`)

    return ctx.text("OK")
})




export default {
    fetch: app.fetch,
    port: parseInt(process.env.SERVER_PORT || '8080'),
    idleTimeout: 0
};