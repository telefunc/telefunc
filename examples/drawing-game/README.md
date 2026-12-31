A drawing and guessing game on [Cloudflare Workers](https://workers.cloudflare.com/): one draws a word, the others guess it. Alone, you play with the computer. Share the link, and friends join in the middle of a game.

- **The game runs in the room, with [`@telefunc/room`](https://telefunc.com/room):** `Room.host()` runs it on one server at a time. The host picks the words, judges the guesses and keeps the time.
- **The word stays on the server:** the host tells it in a private message to the artist, and to who guessed it. A guess that contains the word is shown to nobody else.
- **Everyone sees the same:** the host's `meta` holds what is public (players, scores, letters, time). The drawing and the guesses are messages to everyone, and the artist's pen is presence.
- **[`Room.allow()`](https://telefunc.com/room-methods) says what a page may do:** only the artist draws, and everything else goes to the host. Zod checks each message, and `src/limits.ts` limits what one visitor can use.
- **It goes on when a server stops:** another one takes over, from the host's `meta`. A page that comes back asks for what it missed, and the room keeps what others send meanwhile (`tail: true`).

## How the code is organized

| File | Role |
|---|---|
| [`src/Game.telefunc.ts`](src/Game.telefunc.ts) | Join a game: who may do what, and who hosts it. |
| [`src/server/game.ts`](src/server/game.ts) | The rules, from top to bottom. |
| [`src/server/messages.ts`](src/server/messages.ts), [`src/limits.ts`](src/limits.ts) | What a page may send, and how much. |
| [`src/server/computer.ts`](src/server/computer.ts), [`src/server/words.ts`](src/server/words.ts) | The computer that draws and guesses, and the words. |
| [`src/shared.ts`](src/shared.ts) | The types and the drawing that both sides know. |
| [`src/client/GameClient.ts`](src/client/GameClient.ts) | A page's side of the game: join, and catch up. |
| [`src/client/ink.ts`](src/client/ink.ts), [`src/client/usePen.ts`](src/client/usePen.ts) | The canvas, and the pen for mouse, touch and keyboard. |
| [`src/client/`](src/client/) | The React interface. `ui/` has the parts from shadcn/ui. |

## Run it locally

```bash
git clone git@github.com:telefunc/telefunc
cd telefunc/
pnpm install
pnpm run build
cd examples/drawing-game/
pnpm run dev
```

Then open http://localhost:3000, and the link behind "Share" in a second tab.

To run the production build in Cloudflare's local runtime (no account needed):

```bash
pnpm run preview
```

## Deploy

```bash
pnpm exec cf auth login
pnpm run build
pnpm run deploy
```

The pages that may frame the game are listed in [`public/_headers`](public/_headers), after `frame-ancestors`.

## Credits

- The first picture comes from [opening.ts](src/server/opening.ts). Later computer drawings are from [Quick, Draw!](https://quickdraw.withgoogle.com/data), made available by Google under [CC BY 4.0](https://creativecommons.org/licenses/by/4.0/). `doodles.json` has two of them for each of 83 words. `guesser.json` has the weights with which the computer guesses, fitted to 900 doodles of each word.
- The players' faces are [Critters](https://www.dicebear.com/styles/critters/) by DiceBear, CC0 1.0.
