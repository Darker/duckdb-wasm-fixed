/// <reference lib="webworker" />

import { AsyncDuckDBDispatcher, WorkerResponseVariant, WorkerRequestVariant, WorkerResponseType } from '../parallel';
import { DuckDB } from '../bindings/bindings_browser_eh';
import { DuckDBBindings } from '../bindings';
import { BROWSER_RUNTIME } from '../bindings/runtime_browser';
import { InstantiationProgress } from '../bindings/progress';
import { LogEvent, LogLevel, LogOrigin, LogTopic } from '../log';


declare const self: SharedWorkerGlobalScope;
declare const globalThis: SharedWorkerGlobalScope;

type WorkerMessageListener = (request: MessageEvent<WorkerRequestVariant>) => Promise<void>;

class PortMapping {
    lastMessageTime: number = 0;
    constructor(
        readonly portId: number,
        readonly port: MessagePort,
        readonly listener: WorkerMessageListener
    ) { }
}

/** The duckdb worker API for web workers */
class SharedWebWorker extends AsyncDuckDBDispatcher {
    protected messageMapping = new Map<number, null>();
    protected portMapping = new Map<number, PortMapping>;
    private nextPortId = 0;
    constructor() {
        super();

    }

    public async onMessage(request: WorkerRequestVariant) {
        await super.onMessage(request);
    }

    public async onNativeMessage(request: MessageEvent<WorkerRequestVariant>) {
        // find port
        const sourcePort = request.ports[0];
        let newWorkerRequest = null;
        for (const [id, mapping] of this.portMapping.entries()) {
            if (mapping.port === sourcePort) {
                // WorkerRequestVariant is immutable
                newWorkerRequest = { ...request.data, portId: mapping.portId };
                break;
            }
        }
        if (newWorkerRequest === null) {
            this.broadcastWorkerError(
                "Failed to find a port based on message port value",
                request.data.messageId
            );
            return null;
        }
        await super.onMessage(newWorkerRequest);
    }

    public registerPort(port: MessagePort) {
        const portId = ++this.nextPortId;
        this.portMapping.set(portId,
            new PortMapping(portId, port, async (msg) => { await this.onNativeMessage(msg) })
        );
    }


    /** Post a response back to the main thread */
    protected postMessage(response: WorkerResponseVariant, transfer: ArrayBuffer[]) {
        // for now, treat 0 as broadcast
        if (response.portId === 0 || response.portId === undefined) {
            for (const mapping of this.portMapping.values()) {
                mapping.port.postMessage(response, transfer);
            }
        }
        else {
            const port = this.portMapping.get(response.portId);
            if (port) {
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
        const bindings = new DuckDB(this, BROWSER_RUNTIME, mainModuleURL, pthreadWorkerURL);
        return await bindings.instantiate(progress);
    }
}

/** Register the worker */
export function registerWorker(): void {
    const api = new SharedWebWorker();


    globalThis.onconnect = (event: MessageEvent<WorkerRequestVariant>) => {
        const port = event.source;
        if (port) {
            api.registerPort(event.ports[0]);
        }
    };


}

registerWorker();
