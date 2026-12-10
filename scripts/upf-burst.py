"""Run one binary upload experiment through a temporary UE port-forward."""
import asyncio

from experiment import port_forward
from traffic_generator import arguments, failed, run_uploads


def main():
    args = arguments()
    args.context = args.context or "minikube"
    args.output.mkdir(parents=True, exist_ok=True)
    with port_forward(args.context, args.port, args.output):
        summary = asyncio.run(run_uploads(args))
    raise SystemExit(failed(summary))


if __name__ == "__main__":
    main()
