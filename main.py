from src.generator import Traffic_data_generator
from src.validator import DataValidator
from src.exporter import TrafficDataExporter
from src.producer import TrafficKafkaProducer
from src.config import Simulation_Config


def main():

    # Initialize configuration
    config = Simulation_Config(random_seed=None)

    # Initialize project components
    generator = Traffic_data_generator(config=config)
    validator = DataValidator(config=config)
    exporter = TrafficDataExporter(output_dir="data")
    producer = TrafficKafkaProducer()

    # Start event stream
    stream = generator.generate_events()

    batch_size = 5
    batch = []

    print("Traffic simulation started...")
    print("Press Ctrl+C to stop the simulation.")

    try:
        while True:

            # Generate events
            event = next(stream)
            batch.append(event)

            # Export when batch is full
            if len(batch) == batch_size:

                is_valid, errors = validator.validate_events(batch)

                if is_valid:
                    file_path = exporter.export_to_csv(batch)
                    producer.send_events(batch)

                    print(f"{len(batch)} events exported successfully")
                    print(f"File: {file_path}")

                else:
                    print("Batch validation failed!")

                    for error in errors:
                        print(error)

                batch.clear()

    except KeyboardInterrupt:

        print("\nStopping simulation...")

        # Export remaining events before stopping
        if batch:
            is_valid, errors = validator.validate_events(batch)

            if is_valid:
                file_path = exporter.export_to_csv(batch)
                producer.send_events(batch)

                print(f"{len(batch)} remaining events exported")
                print(f"File: {file_path}")

            else:
                print("Remaining batch could not be exported:")
                for error in errors:
                    print(error)

        producer.close()
        print("Traffic simulation stopped successfully.")


if __name__ == "__main__":
    main()

