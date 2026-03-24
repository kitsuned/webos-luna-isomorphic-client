import { AsyncSink } from '@kitsuned/async-utils';

type AnyRecord = Record<string, any>;

export type LunaErrorResponse = {
	returnValue: false;
	errorCode?: number;
	errorText: string;
};

export type LunaSuccessResponse<T> = { returnValue?: true } & T;

export type LunaResponse<T extends AnyRecord> = LunaSuccessResponse<T> | LunaErrorResponse;

export type RequestOptions = {
	assert?: boolean;
};

export function assertLunaResponse<T>(response: T): asserts response is LunaSuccessResponse<T> {
	if (typeof response !== 'object' || response === null) {
		throw new Error('Excepted Luna response to be an object');
	}

	if ('returnValue' in response && response.returnValue === false) {
		const { errorText = 'unknown error', errorCode = null } = response as unknown as LunaErrorResponse;

		throw new Error(`Luna Service Error: ${
			errorCode !== null ? `${errorText} (code=${errorCode})` : errorText
		}`);
	}
}

export abstract class LunaClient {
	public abstract readonly id: string | null;

	public abstract subscribe<T extends AnyRecord>(
		uri: string,
		params: AnyRecord,
		callback: (response: LunaResponse<T>) => void,
	): () => void;

	public stream<T extends AnyRecord>(
		uri: string,
		params?: AnyRecord,
		options?: { assert: true },
	): AsyncGenerator<LunaSuccessResponse<T>, void>;

	public stream<T extends AnyRecord>(
		uri: string,
		params?: AnyRecord,
		options?: { assert?: false },
	): AsyncGenerator<LunaResponse<T>, void>;

	public async* stream<T extends AnyRecord>(
		uri: string,
		params: AnyRecord = { subscribe: true },
		{ assert = true }: RequestOptions = {},
	): AsyncGenerator<LunaResponse<T>, void> {
		const sink = new AsyncSink<LunaResponse<T>>();
		const cancel = this.subscribe<T>(uri, params, payload => sink.push(payload));

		try {
			if (!assert) {
				return yield* sink;
			}

			for await (const message of sink) {
				assertLunaResponse(message);

				yield message;
			}
		} finally {
			cancel();
		}
	}

	public oneshot<T extends AnyRecord>(
		uri: string,
		params?: AnyRecord,
		options?: { assert: true },
	): Promise<LunaSuccessResponse<T>>;

	public oneshot<T extends AnyRecord>(
		uri: string,
		params?: AnyRecord,
		options?: { assert?: false },
	): Promise<LunaResponse<T>>;

	public oneshot<T extends AnyRecord>(
		uri: string,
		params: AnyRecord = {},
		{ assert = true }: RequestOptions = {},
	): Promise<LunaResponse<T>> {
		return new Promise((resolve, reject) => {
			const cancel = this.subscribe(uri, params, response => {
				try {
					if (assert) {
						assertLunaResponse(response);
					}

					resolve(response);
				} catch (error) {
					reject(error);
				} finally {
					cancel();
				}
			});
		});
	}
}
