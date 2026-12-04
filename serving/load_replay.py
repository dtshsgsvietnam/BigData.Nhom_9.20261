"""Load a finalized replay artifact into the replay serving table."""

from serving.load_history import main


if __name__ == "__main__":
    main(branch="replay")
