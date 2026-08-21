# Hermes Local Router

Hermes Local Router is an OpenAI-compatible API router designed to unify multiple local Large Language Models (LLMs) behind a single endpoint.

Instead of configuring every application to connect directly to a specific inference server, Hermes Local Router acts as an intelligent gateway capable of forwarding requests to one or more local model providers while exposing a familiar OpenAI API interface.

The long-term goal is to make running and orchestrating local AI models as simple as pointing your application to one API URL.

---

## Features

* OpenAI-compatible API
* Forward requests to local inference servers
* Simple drop-in replacement for OpenAI endpoints
* Designed for LM Studio, Ollama, vLLM and other OpenAI-compatible providers
* Lightweight FastAPI implementation
* Easy to extend with custom routing logic

---

## Planned Features

* Intelligent model routing
* Automatic fallback between models
* Multi-model response aggregation
* Load balancing
* Streaming support
* Request logging
* Metrics dashboard
* Configuration through YAML or JSON
* Authentication support
* Plugin system
* GPU-aware routing
* Model capability detection

---

## Project Goals

Hermes Local Router aims to solve several common problems encountered when running local LLMs:

* Applications often expect a single OpenAI-compatible endpoint.
* Different local providers expose slightly different APIs.
* Switching between models usually requires changing application settings.
* Running multiple GPUs or multiple inference servers becomes difficult to manage.

This project provides a unified API that abstracts those differences away.

---

## Architecture

```
                Client Application
                       │
                       ▼
            Hermes Local Router
                       │
        ┌──────────────┼──────────────┐
        ▼              ▼              ▼
    LM Studio       Ollama         vLLM
        │              │              │
        ▼              ▼              ▼
   Local Models   Local Models   Local Models
```

---

## Installation

Clone the repository:

```bash
git clone git@github.com:PedroDGR96/hermes-localrouter.git
cd hermes-localrouter
```

Create a virtual environment:

```bash
python -m venv .venv
```

Activate it:

Linux:

```bash
source .venv/bin/activate
```

Windows:

```powershell
.venv\Scripts\activate
```

Install dependencies:

```bash
pip install -r requirements.txt
```

Run the server:

```bash
python main.py
```

---

## Example

Example OpenAI-compatible request:

```bash
curl http://localhost:8000/v1/chat/completions \
  -H "Content-Type: application/json" \
  -d '{
        "model":"local-model",
        "messages":[
          {
            "role":"user",
            "content":"Hello!"
          }
        ]
      }'
```

---

## Roadmap

* [x] Initial FastAPI router
* [x] OpenAI-compatible endpoints
* [ ] Multi-provider support
* [ ] Model discovery
* [ ] Automatic routing
* [ ] Ensemble responses
* [ ] Configuration system
* [ ] Web dashboard
* [ ] Docker support
* [ ] Unit tests
* [ ] Documentation

---

## Contributing

Contributions, suggestions, and bug reports are welcome.

If you have ideas for improving the router, feel free to open an issue or submit a pull request.

---


## License

This project is licensed under the Apache License 2.0. See the LICENSE file for details.
