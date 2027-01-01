Example of using Telefunc with [React Native](https://reactnative.dev/) and [Expo](https://expo.dev/).

Build Telefunc from the repository root with `pnpm install && pnpm run build`. Then start the server in this directory.

```bash
pnpm install --ignore-workspace
pnpm run server
```

In a second terminal, run `pnpm run web` to open the app in your browser.

To try it on your phone, replace `localhost` in `App.jsx` with your computer's address on the same network.
Run `pnpm start` and scan the QR code with Expo Go. You should see "Welcome Eva".
