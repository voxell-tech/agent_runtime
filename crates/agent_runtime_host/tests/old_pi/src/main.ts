// A runtime speaking a protocol version no host knows: it says hello and waits for its answer.
import { createInterface } from "node:readline";

const runtime = process.argv[process.argv.indexOf("--runtime") + 1];
process.stdout.write(
    `${JSON.stringify({
        type: "hello",
        id: "r1",
        v: "9.0.0",
        versions: ["9.0.0"],
        adapter: "old",
        harness: "old",
        runtime,
        store: "created",
        capabilities: [],
    })}\n`,
);
createInterface({ input: process.stdin }).on("line", () => process.exit(0));
