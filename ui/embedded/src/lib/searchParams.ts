export type ParamChanges = Record<string, string | undefined>;

export function changeParams(current: URLSearchParams, changes: ParamChanges, resetOffset: boolean): URLSearchParams {
	const next = new URLSearchParams(current);
	for (const [key, value] of Object.entries(changes)) {
		if (value === undefined || value === '') next.delete(key);
		else next.set(key, value);
	}
	if (resetOffset) next.delete('offset');
	return next;
}
