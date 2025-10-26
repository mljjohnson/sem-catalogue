# OpenAI Responses API Guide

## Overview

The OpenAI Responses API allows you to extract structured data from text and images by enforcing a JSON schema. This ensures the AI returns data in exactly the format you need.

## Key Concepts

1. **Multimodal Input**: You can provide text, HTML, and images in a single request
2. **JSON Schema Enforcement**: Define the exact structure you want, and OpenAI will guarantee valid JSON output
3. **Structured Extraction**: Perfect for web scraping, data extraction, and content analysis

---

## Basic API Call Structure

```python
from openai import AsyncOpenAI
import json

client = AsyncOpenAI(api_key="your-api-key")

response = await client.responses.create(
    model="gpt-5",  # or your preferred model
    input=[
        {
            "role": "system",
            "content": [{"type": "input_text", "text": "You are an extraction engine"}]
        },
        {
            "role": "user",
            "content": [
                {"type": "input_text", "text": "Your instructions here"},
                {"type": "input_text", "text": "Your content to analyze"}
            ]
        }
    ],
    text={
        "format": {
            "type": "json_schema",
            "name": "your_schema_name",
            "schema": your_json_schema
        }
    }
)
```

---

## JSON Schema Definition

The schema defines the structure of your output. Example:

```python
schema = {
    "type": "object",
    "additionalProperties": False,  # Prevents extra keys
    "properties": {
        "url": {"type": "string"},
        "page_type": {
            "type": "string",
            "enum": ["listing", "single_product"]  # Constrain to specific values
        },
        "has_promotions": {"type": "boolean"},
        "listings": {
            "type": "array",
            "items": {
                "type": "object",
                "properties": {
                    "brand_name": {"type": "string"},
                    "product_name": {"type": "string"},
                    "affiliate_link": {"type": "string"},
                    "position": {"type": "string"}
                },
                "required": ["brand_name", "product_name", "affiliate_link", "position"]
            }
        }
    },
    "required": ["url", "page_type", "has_promotions", "listings"]
}
```

### Schema Rules

- `"type"`: `"string"`, `"number"`, `"boolean"`, `"array"`, `"object"`
- `"enum"`: Restrict to specific values
- `"required"`: Fields that must be present
- `"additionalProperties": False`: Reject unexpected fields
- `"items"`: Schema for array elements

---

## Adding Images to Requests

You can include screenshots or images for visual analysis:

```python
import base64

# Convert image bytes to base64
screenshot_b64 = base64.b64encode(screenshot_bytes).decode("ascii")

content_parts = [
    {"type": "input_text", "text": "Your text content"},
    {
        "type": "input_image",
        "image_url": f"data:image/png;base64,{screenshot_b64}",
        "detail": "high"  # or "low" for faster processing
    }
]
```

---

## Extracting the JSON Response

```python
# Make the API call
resp = await client.responses.create(...)

# Extract the output text
output_text = resp.output_text  # Modern SDK
# OR for older SDKs:
# output_text = resp.output[0].content[0].text

# Parse JSON
data = json.loads(output_text)

# Now use the structured data
print(data["page_type"])
for listing in data["listings"]:
    print(f"{listing['brand_name']}: {listing['product_name']}")
```

---

## Complete Real-World Example

Here's a simplified version of our SEM catalogue extraction:

```python
import json
from openai import AsyncOpenAI

async def extract_page_data(url: str, html: str) -> dict:
    client = AsyncOpenAI(api_key="your-api-key")
    
    # Define the structure you want
    schema = {
        "type": "object",
        "additionalProperties": False,
        "properties": {
            "url": {"type": "string"},
            "page_type": {
                "type": "string",
                "enum": ["listing", "single_product"]
            },
            "listings": {
                "type": "array",
                "items": {
                    "type": "object",
                    "properties": {
                        "brand_name": {"type": "string"},
                        "product_name": {"type": "string"},
                        "affiliate_link": {"type": "string"},
                        "position": {"type": "string"},
                        "has_promotion": {"type": "boolean"}
                    },
                    "required": ["brand_name", "product_name", "affiliate_link", "position", "has_promotion"]
                }
            }
        },
        "required": ["url", "page_type", "listings"]
    }
    
    # Build the prompt
    instructions = f"""
    Extract structured data from this webpage.
    
    Rules:
    - Set page_type='listing' for pages with multiple products
    - Set page_type='single_product' for single product pages
    - Extract each product's brand, name, and affiliate link
    - Position should be P1, P2, P3, etc. in visual order
    
    Page URL: {url}
    """
    
    # Make the API call
    response = await client.responses.create(
        model="gpt-4o-2024-08-06",
        input=[
            {
                "role": "system",
                "content": [
                    {"type": "input_text", "text": "You are a data extraction engine. Output strict JSON."}
                ]
            },
            {
                "role": "user",
                "content": [
                    {"type": "input_text", "text": f"Schema:\n{json.dumps(schema)}"},
                    {"type": "input_text", "text": instructions},
                    {"type": "input_text", "text": html}
                ]
            }
        ],
        text={
            "format": {
                "type": "json_schema",
                "name": "page_extraction",
                "schema": schema
            }
        }
    )
    
    # Parse the structured output
    output_text = response.output_text
    data = json.loads(output_text)
    
    return data


# Example usage
result = await extract_page_data(
    url="https://example.com/best-credit-cards",
    html="<html>...</html>"
)

print(json.dumps(result, indent=2))
```

---

## Example JSON Output

Given a credit card comparison page, the API would return:

```json
{
  "url": "https://example.com/best-credit-cards",
  "page_type": "listing",
  "listings": [
    {
      "brand_name": "Chase",
      "product_name": "Sapphire Preferred",
      "affiliate_link": "https://www.chase.com/...",
      "position": "P1",
      "has_promotion": true
    },
    {
      "brand_name": "American Express",
      "product_name": "Gold Card",
      "affiliate_link": "https://www.americanexpress.com/...",
      "position": "P2",
      "has_promotion": false
    },
    {
      "brand_name": "Capital One",
      "product_name": "Venture Rewards",
      "affiliate_link": "https://www.capitalone.com/...",
      "position": "P3",
      "has_promotion": true
    }
  ]
}
```

---

## Best Practices

1. **Clean your HTML**: Remove scripts, styles, and navigation to reduce token usage
2. **Be specific in prompts**: Clear instructions = better extraction quality
3. **Use enum for categories**: Constrain outputs to valid values
4. **Set required fields**: Ensure critical data is always present
5. **Handle errors**: Wrap API calls in try-catch and check for null responses
6. **Test schema thoroughly**: Invalid schemas will cause API errors

---

## Error Handling

```python
try:
    resp = await client.responses.create(...)
    if resp is None:
        raise RuntimeError("No response received from OpenAI")
    
    output_text = resp.output_text
    data = json.loads(output_text)
    
except json.JSONDecodeError as e:
    # Schema validation failed or malformed JSON
    print(f"JSON parsing error: {e}")
    
except Exception as e:
    # API error, rate limit, etc.
    print(f"OpenAI API error: {e}")
```

---

## Cost Optimization

- **Clean HTML**: Remove unnecessary tags to reduce input tokens
- **Use 'low' detail for images**: Faster and cheaper if high resolution isn't needed
- **Batch requests**: Process multiple pages concurrently with `asyncio`
- **Cache results**: Don't re-process unchanged pages

---

## Our Implementation

See `backend/app/ai/extract.py` for the full implementation used in this project, which includes:
- HTML cleaning with BeautifulSoup
- Multimodal input (HTML + screenshots)
- Complex nested schema with 20+ fields
- Brand/product detection hints
- Error handling and retries

