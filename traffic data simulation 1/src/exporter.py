from pathlib import Path
import pandas as pd


class TrafficDataExporter:

    def __init__(self, output_dir="data"):
        # Get the project root directory
        project_root = Path(__file__).resolve().parent.parent

        # Get the absolute path of the data folder
        self.output_dir = Path(output_dir)

        if not self.output_dir.is_absolute():
            self.output_dir = project_root / self.output_dir

        # Create data folder if it doesn't exist
        self.output_dir.mkdir(parents=True, exist_ok=True)

    def export_to_csv(self, events, filename="traffic_events.csv"):

        if not events:
            return None

        # Convert events to DataFrame
        df = pd.DataFrame(events)

        # Get CSV file path
        file_path = self.output_dir / filename

        # Check if the file already exists
        file_exists = file_path.exists() and file_path.stat().st_size > 0

        # Append new data to the existing file
        df.to_csv(
            file_path,
            mode="a",
            index=False,
            header=not file_exists
        )

        return file_path