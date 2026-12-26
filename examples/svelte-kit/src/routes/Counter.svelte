<script lang="ts">
import { onCounterIncrement } from './Counter.telefunc'
let { count }: { count: number } = $props()
</script>

<div class="counter">
	<span>Counter: {count}</span>
	<button onclick={async () => {count = await onCounterIncrement(-1)}}>-1</button>
	<button onclick={async () => {count = await onCounterIncrement(+1)}}>+1</button>
	<button onclick={async () => {count = await onCounterIncrement(-10)}}>-10</button>
	<button onclick={async () => {count = await onCounterIncrement(+10)}}>+10</button>
</div>
