# 9router — AI gateway upstream

Xác nhận ngày 2026-11-26. 9router chạy headless trên máy dev, cổng **20128**.

## Kiểm tra

```bash
curl -s "$NINEROUTER_BASE_URL/v1/models" -H "Authorization: Bearer $NINEROUTER_API_KEY" | jq '.data | length'
```

Kết quả: HTTP 200, `307` model trong `data[]`, mỗi entry có `id`.

- `NINEROUTER_BASE_URL=http://127.0.0.1:20128` (dùng `127.0.0.1`, không dùng `localhost`)
- `NINEROUTER_API_KEY` lấy từ biến môi trường của máy, **không ghi vào repo**.

## Model

Id có dạng `<provider>/<model>`. Ví dụ đang có:

```
ocg/glm-5.3
ocg/glm-5.3-flash
ocg/deepseek-v4.1-flash
ocg/kimi-k3
ocg/kimi-k3.1-pro
ocg/qwen3.8-max
ocg/minimax-m3
openrouter/openai/gpt-6.1-sol
```

Ngoài ra có alias combo `nttien` (multi-model, vision/pdf).

## Nối vào LiteLLM

LiteLLM đứng trước 9router; agent chỉ nói chuyện với LiteLLM (`LITELLM_BASE_URL`).
Mỗi model agent dùng khai báo trong `deploy/litellm/config.yaml`:

```yaml
model_list:
  - model_name: fraud-judge
    litellm_params:
      model: openai/ocg/glm-5.3
      api_base: http://host.docker.internal:20128/v1
      api_key: os.environ/NINEROUTER_API_KEY
```

`host.docker.internal` vì 9router chạy trên máy host, không ở trong compose network.
Đổi `model` ở đây là đổi model cho agent mà không cần build lại job.
