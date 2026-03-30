/// <reference lib="webworker" />

import { AsyncDuckDBDispatcher, WorkerResponseVariant, WorkerRequestVariant, WorkerResponseType } from '../parallel';
import { DuckDB } from '../bindings/bindings_browser_eh';
import { DuckDBBindings } from '../bindings';
import { BROWSER_RUNTIME } from '../bindings/runtime_browser';
import { InstantiationProgress } from '../bindings/progress';
import { LogEvent, LogLevel, LogOrigin, LogTopic } from '../log';

console.log("worker loaded");

declare const self: SharedWorkerGlobalScope;
declare const globalThis: SharedWorkerGlobalScope;

type WorkerMessageListener = (request: MessageEvent<WorkerRequestVariant>) => Promise<void>;

class PortMapping {
    lastMessageTime: number = 0;
    constructor(
        readonly portId: number,
        readonly port: MessagePort,
        readonly listener: WorkerMessageListener
    ) {
        this.port.addEventListener("message", listener);
        this.port.start();
    }
}

/** The duckdb worker API for web workers */
class SharedWebWorker extends AsyncDuckDBDispatcher {
    protected messageMapping = new Map<number, null>();
    protected portMapping = new Map<number, PortMapping>;
    private nextPortId = 0;
    constructor() {
        super();
        globalThis.onerror = (e) => {
            console.error(e.error);
            this.broadcastWorkerError(String(e.error));
        }
    }

    public async onMessage(request: WorkerRequestVariant) {
        await super.onMessage(request);
    }

    public async onNativeMessage(request: MessageEvent<WorkerRequestVariant>, portId: number) {
        // find port
        const sourcePort = this.portMapping.get(portId);
        console.log("Message received: ", request.data);
        const newWorkerRequest = { ...request.data, portId };

        if (!sourcePort) {
            this.broadcastWorkerError(
                "Failed to find port #" + portId,
                request.data.messageId
            );
            return null;
        }
        await super.onMessage(newWorkerRequest);
    }

    public registerPort(port: MessagePort) {
        const portId = ++this.nextPortId;
        this.portMapping.set(portId,
            new PortMapping(portId, port, async (msg) => { await this.onNativeMessage(msg, portId) })
        );
        console.log("New port registered as: ", portId);
    }


    /** Post a response back to the main thread */
    protected postMessage(response: WorkerResponseVariant, transfer: ArrayBuffer[]) {
        // for now, treat 0 as broadcast
        if (response.portId === 0 || response.portId === undefined) {
            console.log("Response lacks port ID, sending a broadcast: ", response);
            for (const mapping of this.portMapping.values()) {
                mapping.port.postMessage(response, transfer);
            }
        }
        else {
            const port = this.portMapping.get(response.portId);
            if (port) {
                console.log("Response to " + port.portId + ": ", response);
                port.port.postMessage(response, transfer);
            }
            else {
                // This should log to all other ports (0 is treated as broadcast)
                return this.broadcastWorkerError(
                    "Failed to find a port with ID " + String(response.portId),
                    response.requestId
                );
            }
        }
    }

    protected broadcastWorkerError(errorMessage: string, requestId: number = 0) {
        this.postMessage({
            type: WorkerResponseType.LOG,
            data: {
                event: LogEvent.ERROR,
                level: LogLevel.ERROR,
                origin: LogOrigin.WEB_WORKER,
                timestamp: new Date(),
                topic: LogTopic.NONE,
                value: errorMessage
            },
            messageId: this._nextMessageId++,
            portId: 0,
            requestId
        }, []);
    }

    /** Instantiate the wasm module */
    protected async instantiate(
        mainModuleURL: string,
        pthreadWorkerURL: string | null,
        progress: (p: InstantiationProgress) => void,
    ): Promise<DuckDBBindings> {
        try {
            const bindings = new DuckDB(this, BROWSER_RUNTIME, mainModuleURL, pthreadWorkerURL);
            return await bindings.instantiate(progress);
        }
        catch (e) {
            console.error(e);
            this.broadcastWorkerError(String(e));
            throw e;
        }
    }
}

/** Register the worker */
export function registerWorker(): void {
    console.log("registerWorker()");
    const api = new SharedWebWorker();

    globalThis.onconnect = (event: MessageEvent<WorkerRequestVariant>) => {
        const port = event.source;
        console.log("Connect", event.source);
        if (event.ports[0]) {
            api.registerPort(event.ports[0]);
        }
    };
}

registerWorker();
