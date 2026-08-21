"""Docker CLI entry point kept separate from the reusable migration implementation."""

from .migrator import main

if __name__ == "__main__":
    main()
