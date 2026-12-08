// Operation fixtures absent from the older T1.5 catalog. Keep their wire
// shapes explicit; registry coverage must never synthesize a passing response.
import type {
  ProviderProtocolCatalog,
  ProviderProtocolContract,
} from "../acceptance/provider_protocol_contracts.ts";
import { readFileSync } from "node:fs";

export function supplement(catalog: ProviderProtocolCatalog): void {
  const provider = (name: string) =>
    catalog.providers.find((p) => p.provider_driver === name)!;
  const clone = (
    c: ProviderProtocolContract,
    patch: Partial<ProviderProtocolContract>,
  ) => ({ ...structuredClone(c), ...patch });
  const png =
    "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mNk+A8AAQUBAScY42YAAAAASUVORK5CYII=";
  const openai = provider("openai");
  const speech = openai.contracts.find((c) => c.operation === "audio.speech")!;
  openai.contracts.push(clone(speech, {
    id: "cloud.llama-server.tts",
    protocol_adapter_id: "llama-server-tts",
    api_types: ["audio.tts"],
    test_model_ids: { "audio.tts": "cloud-llama-tts" },
    required_body_fields: [
      "model",
      "input",
      "speaker_ref_b64",
      "speaker_ref_text",
      "response_format",
    ],
    allowed_body_fields: [
      "model",
      "input",
      "speaker_ref_b64",
      "speaker_ref_text",
      "lang",
      "seed",
      "response_format",
    ],
    body_field_types: {
      model: ["string"],
      input: ["string"],
      speaker_ref_b64: ["string"],
      speaker_ref_text: ["string"],
      response_format: ["string"],
    },
    required_body_values: {
      speaker_ref_b64: readFileSync(
        new URL("../fixtures/speech_8khz_stereo.wav", import.meta.url),
      ).toString("base64"),
      speaker_ref_text: "Mock voice reference",
      response_format: "wav",
    },
    canonical_request_overrides: { output: { media_type: "audio/wav" } },
    success_fixture_base64: readFileSync(
      new URL("../fixtures/speech_8khz_stereo.wav", import.meta.url),
    ).toString("base64"),
    success_content_type: "audio/wav",
  }));
  const responses = openai.contracts.find((c) =>
    c.operation === "responses.create"
  )!;
  const computer = openai.contracts.find((c) =>
    c.api_types.includes("agent.computer_use")
  )!;
  const media: ProviderProtocolContract = clone(responses, {
    id: "cloud.openai.responses.image",
    api_types: ["image.txt2img", "image.img2img"],
    stream_protocol: undefined,
    success_fixture: {
      id: "resp_cloud_image",
      status: "completed",
      output: [{
        type: "image_generation_call",
        id: "ig_cloud",
        status: "completed",
        result: png,
      }],
      usage: { input_tokens: 10, output_tokens: 5, total_tokens: 15 },
    },
  });
  openai.contracts.push(media);
  for (const driver of ["qwen", "openrouter"]) {
    const p = provider(driver),
      base = p.contracts.find((c) => c.operation === "responses.create")!;
    p.contracts.push(
      clone(media, {
        id: `cloud.${driver}.responses.image`,
        protocol_adapter_id: base.protocol_adapter_id,
        path: base.path,
        auth: base.auth,
        error_fixture_key: base.error_fixture_key,
      }),
    );
    p.contracts.push(clone(computer, {
      id: `cloud.${driver}.responses.computer`,
      test_model_ids: {
        "agent.computer_use": openai.test_model_ids["agent.computer_use"],
      },
      protocol_adapter_id: base.protocol_adapter_id,
      path: base.path,
      auth: base.auth,
      error_fixture_key: base.error_fixture_key,
    }));
  }
  const audio = provider("sn-ai-provider").contracts.find((c) =>
    c.id === "sn.audio-chat.v1"
  )!;
  openai.contracts.push(
    clone(audio, {
      id: "cloud.openai.chat.audio",
      protocol_adapter_id: "openai-chat-completions",
      api_types: ["audio.asr", "audio.caption"],
      test_model_ids: {
        "audio.asr": "gpt-audio",
        "audio.caption": "gpt-audio",
      },
      auth: { kind: "header", name: "authorization", prefix: "Bearer " },
    }),
  );
  const gemini = provider("google-gemini");
  const interaction = gemini.contracts.find((c) =>
    c.id === "gemini.interactions.v1beta"
  )!;
  gemini.contracts.push(
    clone(interaction, {
      id: "cloud.gemini.background",
      operation: "interactions.background",
      async_protocol: "gemini_interactions",
      stream_protocol: undefined,
      execution_modes: ["background"],
      async_steps: [{
        name: "poll",
        http_method: "GET",
        path: "/v1beta/interactions/interaction_mock_1",
      }, {
        name: "result",
        http_method: "GET",
        path: "/v1beta/interactions/interaction_mock_1",
      }],
    }),
  );
  const generate = gemini.contracts.find((c) =>
    c.operation === "models.generateContent"
  )!;
  gemini.contracts.push(
    clone(generate, {
      id: "cloud.gemini.generate.stream",
      api_types: ["llm"],
      path: "/v1beta/models/{model}:streamGenerateContent",
      stream_protocol: "gemini_generate_content",
      execution_modes: ["stream"],
    }),
  );
  gemini.contracts.push(
    clone(interaction, {
      id: "cloud.gemini.predict",
      protocol_adapter_id: "gemini-generate-content",
      operation: "models.predictLongRunning",
      api_types: ["video.generate", "video.extend"],
      path: "/v1beta/models/{model}:predictLongRunning",
      stream_protocol: undefined,
      async_protocol: "google_lro",
      required_body_fields: ["instances"],
      allowed_body_fields: ["instances", "parameters"],
      body_field_types: { instances: ["array"], parameters: ["object"] },
      required_body_paths: [],
      forbidden_body_paths: [],
      required_body_values: {},
      generation_config: undefined,
      success_fixture: { name: "operations/gemini_mock_1" },
      async_steps: [{
        name: "poll",
        http_method: "GET",
        path: "/v1beta/operations/gemini_mock_1",
      }, {
        name: "result",
        http_method: "GET",
        path: "/v1beta/operations/gemini_mock_1",
      }],
    }),
  );
  const minimax = provider("minimax"),
    v2 = minimax.contracts.find((c) =>
      c.operation === "video_generation.v2.create"
    )!;
  minimax.contracts.push(
    clone(v2, {
      id: "cloud.minimax.video.v1",
      operation: "video_generation.create",
      path: "/v1/video_generation",
      async_protocol: "minimax_video",
      async_steps: [{
        name: "poll",
        http_method: "GET",
        path: "/v1/query/video_generation",
        required_query_fields: ["task_id"],
      }, {
        name: "result",
        http_method: "GET",
        path: "/v1/files/retrieve",
        required_query_fields: ["file_id"],
      }],
      success_fixture: {
        task_id: "minimax_video_mock_1",
        base_resp: { status_code: 0 },
      },
    }),
  );
  const fal = provider("fal"), queue = fal.contracts[0];
  for (
    const api of [
      "image.txt2img",
      "image.img2img",
      "image.inpaint",
      "audio.tts",
      "audio.asr",
      "audio.music",
    ]
  ) {
    const model = `fal-ai/cloud-${api.replaceAll(".", "-")}`;
    fal.test_model_ids[api] = model;
    const required = api === "image.txt2img" || api === "audio.music"
      ? ["prompt"]
      : api === "audio.tts"
      ? ["text"]
      : api === "audio.asr"
      ? ["audio_url"]
      : api === "image.inpaint"
      ? ["image_url", "mask_url"]
      : ["image_url"];
    const result = api === "audio.asr"
      ? { text: "cloud transcription" }
      : api.startsWith("audio.")
      ? {
        audio: {
          url: "http://mock-artifact/artifacts/result.wav",
          content_type: "audio/wav",
        },
      }
      : {
        images: [{
          url: "http://mock-artifact/artifacts/result.png",
          content_type: "image/png",
        }],
      };
    fal.contracts.push(
      clone(queue, {
        id: `cloud.fal.${api}`,
        path: `/${model}`,
        api_types: [api],
        test_model_ids: { [api]: model },
        required_body_fields: required,
        allowed_body_fields: [
          "prompt",
          "text",
          "image_url",
          "mask_url",
          "audio_url",
          "voice",
          "lyrics",
          "seed",
          "num_images",
          "image_size",
        ],
        body_field_types: Object.fromEntries(
          required.map((key) => [key, ["string"]]),
        ),
        success_fixture: {
          request_id: "fal_mock_1",
          response_url: `http://mock/${model}/requests/fal_mock_1/response`,
          status_url: `http://mock/${model}/requests/fal_mock_1/status`,
          cancel_url: `http://mock/${model}/requests/fal_mock_1/cancel`,
        },
        async_result_fixture: result,
        async_steps: queue.async_steps?.map((step) => ({
          ...step,
          path: step.path.replace("/fal-ai/esrgan", `/${model}`),
        })),
      }),
    );
  }
}
