# Agent image inputs

`ctx.agent` accepts optional inline image inputs:

```ts
await ctx.agent({
  prompt: 'Compare these two images in their supplied order.',
  images: [
    { mime: 'image/jpeg', data: firstJpegBase64 },
    { mime: 'image/jpeg', data: lastJpegBase64 },
  ],
}, { model: 'your-vision-model' })
```

`data` contains base64 image bytes, not a URL or a data-URL prefix. JPEG and
PNG are supported. Each invocation accepts at most eight images and 12 MiB of
base64 data. Invalid inputs fail explicitly before the harness call.

The workflow worker sends a native harness user message containing text and
image content blocks to both `harness::spawn` and `harness::send`. It does not
serialize images into prompt text. Text-only invocations keep their existing
string request shape. Response-validation retries use the existing transcript,
which already contains the images.

Deploy the updated SDK and native workflow worker together. The installed
harness, router and model provider must support image content blocks, and the
selected inference model must support vision. For llama.cpp GGUF models this
normally requires the corresponding vision projector (`--mmproj`) in addition
to the language-model weights. The SDK does not configure the inference server
or change the selected model.

Images are retained as part of workflow and harness state. Send only images
that are permitted for the configured inference environment.
