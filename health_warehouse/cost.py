"""Read tagged warehouse charges from AWS Cost Explorer."""

import argparse
import json
from collections import defaultdict
from datetime import date
from decimal import Decimal

import boto3


def cost(client, project: str, start: date, end: date) -> dict:
    if end <= start:
        raise ValueError("end date is exclusive and must follow start date")
    args = {
        "TimePeriod": {"Start": start.isoformat(), "End": end.isoformat()},
        "Granularity": "DAILY",
        "Metrics": ["UnblendedCost"],
        "Filter": {"Tags": {"Key": "Project", "Values": [project]}},
        "GroupBy": [{"Type": "DIMENSION", "Key": "SERVICE"}],
    }
    services = defaultdict(Decimal)
    units = set()
    estimated = False
    while True:
        response = client.get_cost_and_usage(**args)
        for day in response["ResultsByTime"]:
            estimated |= day["Estimated"]
            for group in day["Groups"]:
                metric = group["Metrics"]["UnblendedCost"]
                services[group["Keys"][0]] += Decimal(metric["Amount"])
                units.add(metric["Unit"])
        token = response.get("NextPageToken")
        if not token:
            break
        args["NextPageToken"] = token
    if len(units) > 1:
        raise ValueError("Cost Explorer returned multiple billing currencies")
    return {
        "project": project,
        "start": start.isoformat(),
        "end_exclusive": end.isoformat(),
        "estimated": estimated,
        "unit": next(iter(units), None),
        "total": str(sum(services.values())) if units else None,
        "services": {name: str(amount) for name, amount in services.items()},
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--project", required=True)
    parser.add_argument("--start", type=date.fromisoformat, required=True)
    parser.add_argument("--end", type=date.fromisoformat, required=True)
    args = parser.parse_args()
    report = cost(boto3.client("ce", region_name="us-east-1"), args.project, args.start, args.end)
    print(json.dumps(report, indent=2))


if __name__ == "__main__":
    main()
