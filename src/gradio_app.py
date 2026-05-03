import json
import logging
from typing import Iterator

import gradio as gr
import httpx

logger = logging.getLogger(__name__)

# Configuration
API_BASE_URL = "http://localhost:8000/api/v1"
DEFAULT_MODEL = "llama3.2:1b"
AVAILABLE_CATEGORIES = ["cs.AI", "cs.LG"]

CUSTOM_CSS = """
.gradio-container {
    font-size: 18px !important;
}
.response-markdown,
.status-markdown {
    font-size: 18px !important;
    line-height: 1.65 !important;
}
.response-markdown h1,
.response-markdown h2,
.response-markdown h3,
.status-markdown h1,
.status-markdown h2,
.status-markdown h3 {
    font-size: 1.25em !important;
}
textarea,
input,
button,
.gr-button {
    font-size: 17px !important;
}
"""


async def stream_response(
    query: str, top_k: int = 3, use_hybrid: bool = True, model: str = DEFAULT_MODEL, categories: str = ""
) -> Iterator[str]:
    """Stream response from the RAG API"""
    if not query.strip():
        yield "Please enter a question."
        return

    # Parse categories
    category_list = [cat.strip() for cat in categories.split(",") if cat.strip()] if categories else None

    # Prepare request payload
    payload = {"query": query, "top_k": top_k, "use_hybrid": use_hybrid, "model": model, "categories": category_list}

    try:
        url = f"{API_BASE_URL}/stream"
        timeout = httpx.Timeout(connect=10.0, read=None, write=30.0, pool=10.0)
        async with httpx.AsyncClient(timeout=timeout) as client:
            async with client.stream("POST", url, json=payload, headers={"Accept": "text/plain"}) as response:
                if response.status_code != 200:
                    yield f"Error: API returned status {response.status_code}"
                    return

                current_answer = ""
                sources = []
                chunks_used = 0
                search_mode = ""

                async for line in response.aiter_lines():
                    if line.startswith("data: "):
                        data_str = line[6:]  # Remove "data: " prefix
                        try:
                            data = json.loads(data_str)

                            # Handle error
                            if "error" in data:
                                yield f"Error: {data['error']}"
                                return

                            # Handle metadata
                            if "sources" in data:
                                sources = data["sources"]
                                chunks_used = data.get("chunks_used", 0)
                                search_mode = data.get("search_mode", "unknown")
                                continue

                            # Handle streaming chunks
                            if "chunk" in data:
                                current_answer += data["chunk"]
                                # Format response with sources if we have them
                                formatted_response = current_answer
                                if sources or chunks_used:
                                    formatted_response += f"\n\n**Search Info:**\n"
                                    formatted_response += f"- Mode: {search_mode}\n"
                                    formatted_response += f"- Chunks used: {chunks_used}\n"
                                    if sources:
                                        formatted_response += f"- Sources: {len(sources)} papers\n"
                                        for i, source in enumerate(sources[:3], 1):  # Show first 3 sources
                                            formatted_response += f"  {i}. [{source.split('/')[-1]}]({source})\n"
                                        if len(sources) > 3:
                                            formatted_response += f"  ... and {len(sources) - 3} more\n"

                                yield formatted_response

                            # Handle completion
                            if data.get("done", False):
                                final_answer = data.get("answer", current_answer)
                                if final_answer != current_answer:
                                    current_answer = final_answer

                                # Final formatted response
                                formatted_response = current_answer
                                if sources or chunks_used:
                                    formatted_response += f"\n\n**Search Info:**\n"
                                    formatted_response += f"- Mode: {search_mode}\n"
                                    formatted_response += f"- Chunks used: {chunks_used}\n"
                                    if sources:
                                        formatted_response += f"- Sources: {len(sources)} papers\n"
                                        for i, source in enumerate(sources[:3], 1):
                                            formatted_response += f"  {i}. [{source.split('/')[-1]}]({source})\n"
                                        if len(sources) > 3:
                                            formatted_response += f"  ... and {len(sources) - 3} more\n"

                                yield formatted_response
                                break

                        except json.JSONDecodeError:
                            continue  # Skip malformed JSON lines

    except httpx.RequestError as e:
        yield f"Connection error: {str(e)}\nMake sure the API server is running at {API_BASE_URL}"
    except Exception as e:
        yield f"Unexpected error: {str(e)}"


async def load_paper_status() -> tuple[str, list[list], list[list]]:
    """Load PostgreSQL/OpenSearch/Airflow status for the UI."""
    try:
        async with httpx.AsyncClient(timeout=20.0) as client:
            response = await client.get(f"{API_BASE_URL}/status/papers")
            response.raise_for_status()
            data = response.json()

        summary = data["summary"]
        airflow = data.get("airflow") or {}
        next_run = airflow.get("next_run_create_after") or airflow.get("next_dagrun") or "unknown"
        paused = "paused" if airflow.get("is_paused") else "active"
        schedule = airflow.get("schedule") or "unknown"

        status_text = (
            f"### Paper Index Status\n\n"
            f"- PostgreSQL papers: **{summary['postgres_papers']}**\n"
            f"- Papers with parsed text: **{summary['postgres_papers_with_text']}**\n"
            f"- Papers chunked in OpenSearch: **{summary['opensearch_chunked_papers']}**\n"
            f"- OpenSearch chunks: **{summary['opensearch_chunks']}**\n"
            f"- PostgreSQL-only papers: **{summary['postgres_only_papers']}**\n"
            f"- Airflow DAG: **{paused}**\n"
            f"- Schedule: **{schedule}**\n"
            f"- Next scheduled creation time: **{next_run}**\n"
        )

        chunked_rows = [
            [
                paper["arxiv_id"],
                paper["title"],
                paper["published_date"],
                paper["chunk_count"],
                paper["text_chars"],
            ]
            for paper in data["chunked_papers"]
        ]
        postgres_only_rows = [
            [
                paper["arxiv_id"],
                paper["title"],
                paper["published_date"],
                "yes" if paper["pdf_processed"] else "no",
                paper["text_chars"],
            ]
            for paper in data["postgres_only_papers"]
        ]

        return status_text, chunked_rows, postgres_only_rows
    except Exception as e:
        return f"Could not load paper status: {e}", [], []


def create_gradio_interface():
    """Create and configure the Gradio interface"""

    with gr.Blocks(
        title="arXiv Paper Curator - RAG Chat",
        theme=gr.themes.Soft(),
        css=CUSTOM_CSS,
    ) as interface:
        gr.Markdown(
            """
            # 🔬 arXiv Paper Curator - RAG Chat
            
            Ask questions about machine learning and AI research papers from arXiv.
            The system will search through indexed papers and provide answers with sources.
            """
        )

        with gr.Row():
            with gr.Column(scale=3):
                query_input = gr.Textbox(
                    label="Your Question", placeholder="What are transformers in machine learning?", lines=2, max_lines=5
                )

            with gr.Column(scale=1):
                submit_btn = gr.Button("Ask Question", variant="primary", size="lg")

        with gr.Row():
            with gr.Column():
                with gr.Accordion("Advanced Options", open=False):
                    top_k = gr.Slider(
                        minimum=1,
                        maximum=10,
                        value=3,
                        step=1,
                        label="Number of chunks to retrieve",
                        info="More chunks = more context but slower generation",
                    )

                    use_hybrid = gr.Checkbox(
                        value=True,
                        label="Use hybrid search (BM25 + vector embeddings)",
                        info="Usually better results than keyword-only search",
                    )

                    model_choice = gr.Dropdown(
                        choices=["llama3.2:1b", "llama3.2:3b", "llama3.1:8b", "qwen2.5:7b"],
                        value=DEFAULT_MODEL,
                        label="LLM Model",
                        info="Larger models may give better answers but are slower",
                    )

                    categories = gr.Textbox(
                        label="arXiv Categories (optional)",
                        placeholder="cs.AI, cs.LG, cs.CL",
                        info="Comma-separated. Leave empty for all categories",
                    )

        response_output = gr.Markdown(
            label="Answer", value="Ask a question to get started!", height=400, elem_classes=["response-markdown"]
        )

        with gr.Accordion("Paper Index Status", open=True):
            refresh_status_btn = gr.Button("Refresh Status", variant="secondary")
            status_output = gr.Markdown(value="Loading paper status...", elem_classes=["status-markdown"])
            chunked_table = gr.Dataframe(
                headers=["arXiv ID", "Title", "Published", "Chunks", "Text chars"],
                label="Chunked in OpenSearch",
                interactive=False,
                wrap=True,
            )
            postgres_only_table = gr.Dataframe(
                headers=["arXiv ID", "Title", "Published", "PDF parsed", "Text chars"],
                label="Only in PostgreSQL, not chunked in OpenSearch",
                interactive=False,
                wrap=True,
            )

        # Examples
        gr.Examples(
            examples=[
                ["What are transformers in machine learning?", 3, True, "llama3.2:1b", "cs.AI, cs.LG"],
                ["How do convolutional neural networks work?", 5, True, "llama3.2:1b", "cs.CV, cs.LG"],
                ["What is attention mechanism in deep learning?", 4, False, "llama3.2:1b", "cs.AI"],
                ["Explain reinforcement learning algorithms", 3, True, "llama3.2:1b", "cs.LG, cs.AI"],
                ["What are the latest developments in NLP?", 5, True, "llama3.2:1b", "cs.CL"],
            ],
            inputs=[query_input, top_k, use_hybrid, model_choice, categories],
        )

        # Handle submission
        submit_btn.click(
            fn=stream_response,
            inputs=[query_input, top_k, use_hybrid, model_choice, categories],
            outputs=[response_output],
            show_progress=True,
        )

        # Handle Enter key
        query_input.submit(
            fn=stream_response,
            inputs=[query_input, top_k, use_hybrid, model_choice, categories],
            outputs=[response_output],
            show_progress=True,
        )

        refresh_status_btn.click(
            fn=load_paper_status,
            inputs=[],
            outputs=[status_output, chunked_table, postgres_only_table],
            show_progress=True,
        )

        interface.load(
            fn=load_paper_status,
            inputs=[],
            outputs=[status_output, chunked_table, postgres_only_table],
        )

        gr.Markdown(
            """
            ---
            
            **Note**: Make sure the RAG API server is running at `http://localhost:8000` before using this interface.
            
            **Categories**: cs.AI (Artificial Intelligence), cs.LG (Machine Learning), cs.CL (Computational Linguistics), 
            cs.CV (Computer Vision), cs.NE (Neural Networks), stat.ML (Statistics - Machine Learning)
            """
        )

    return interface


def main():
    """Main entry point for the Gradio app"""
    print("🚀 Starting arXiv Paper Curator Gradio Interface...")
    print(f"📡 API Base URL: {API_BASE_URL}")

    interface = create_gradio_interface()

    # Launch the interface
    interface.launch(
        server_name="0.0.0.0",
        server_port=7861,  # Changed to avoid port conflict
        share=False,
        show_error=True,
        quiet=False,
    )


if __name__ == "__main__":
    main()
