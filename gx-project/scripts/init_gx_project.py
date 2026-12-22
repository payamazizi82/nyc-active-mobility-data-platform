# gx-project/scripts/init_gx_project.py

from pathlib import Path
import great_expectations as gx

# Find the gx-project directory.
GX_PROJECT_ROOT = Path(__file__).resolve().parents[1]

# Define the GX context directory.
GX_CONTEXT_ROOT = GX_PROJECT_ROOT / "gx"

# Check whether the GX context already exists.
context_exists = (GX_CONTEXT_ROOT / "great_expectations.yml").exists()

if context_exists:
    print(f"GX context already exists: {GX_CONTEXT_ROOT}")
else:
    print(f"GX context does not exist. Creating it at: {GX_CONTEXT_ROOT}")

# Create a new context or load the existing one.
context = gx.get_context(
    mode="file",
    project_root_dir=str(
        GX_PROJECT_ROOT
    ),  # it automatically create the gx directory if it does not exist
)

print(f"GX context initialized successfully: {GX_CONTEXT_ROOT}")
print(f"Context type: {type(context).__name__}")
