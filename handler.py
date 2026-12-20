import json
import os
import uuid
import math
import urllib.request
import urllib.parse
import boto3
from datetime import datetime, timedelta, timezone

# ---------------------------------------------------------------------------
# Constants
# ---------------------------------------------------------------------------
TRIPS_TABLE = os.environ.get('TRIPS_TABLE', 'FogRouteTrips')
SNS_TOPIC_ARN = os.environ.get('SNS_TOPIC_ARN', '')

# HTTP timeouts (seconds) so a single slow upstream can't hang the Lambda.
HTTP_TIMEOUT = 10

dynamodb = boto3.resource('dynamodb')
sns = boto3.client('sns')


def get_json(url, timeout=HTTP_TIMEOUT):
    """Fetch JSON from a URL with a hard timeout."""
    with urllib.request.urlopen(url, timeout=timeout) as response:
        return json.loads(response.read().decode())


def geocode(query):
    """Free geocoding via Nominatim (OpenStreetMap). Returns (lat, lon, display_name) or None."""
    url = (
        "https://nominatim.openstreetmap.org/search?"
        f"q={urllib.parse.quote(query)}&format=json&limit=1"
    )
    req = urllib.request.Request(url, headers={'User-Agent': 'FogRoute-Hackathon-Project'})
    try:
        with urllib.request.urlopen(req, timeout=HTTP_TIMEOUT) as response:
            data = json.loads(response.read().decode())
            if data:
                return float(data[0]['lat']), float(data[0]['lon']), data[0]['display_name']
    except Exception as e:
        print(f"Geocoding error for '{query}': {e}")
    return None


def calculate_fog_risk(visibility, humidity, temp, dew_point):
    """Fog Risk Score (0-100).

    Components:
      * visibility risk  = max(0, 100 - visibility_km * 10)   (weight 0.5)
      * humidity risk    = max(0, (humidity - 70) * 3.3)       (weight 0.2)
      * dew-spread risk  = max(0, 100 - spread * 50) if spread < 2°C (weight 0.3)
    """
    vis_risk = max(0, 100 - (visibility * 10))
    hum_risk = max(0, (humidity - 70) * 3.3) if humidity > 70 else 0
    spread = abs(temp - dew_point)
    spread_risk = max(0, 100 - (spread * 50)) if spread < 2 else 0
    total_risk = (vis_risk * 0.5) + (hum_risk * 0.2) + (spread_risk * 0.3)
    return min(100, round(total_risk))


def interpolate_points(start, end, num_points=8):
    """Linearly interpolate `num_points` GPS points between start and end."""
    points = []
    for i in range(num_points):
        fraction = i / (num_points - 1)
        lat = start[0] + (end[0] - start[0]) * fraction
        lon = start[1] + (end[1] - start[1]) * fraction
        points.append((lat, lon))
    return points


def get_weather_data(lat, lon):
    """Fetch Open-Meteo forecast for a single point.

    Requests the local timezone so the caller can index the correct local hour.
    """
    url = (
        "https://api.open-meteo.com/v1/forecast?"
        f"latitude={lat}&longitude={lon}"
        "&hourly=visibility,relative_humidity_2m,temperature_2m,dew_point_2m"
        "&forecast_days=1&timezone=auto"
    )
    return get_json(url)


def safe_hourly_index(hourly_values, curr_hour):
    """Safely index an hourly array, clamping to valid bounds."""
    if not hourly_values:
        return None
    idx = min(max(curr_hour, 0), len(hourly_values) - 1)
    return hourly_values[idx]


def analyze_route(origin_str, dest_str):
    """Core route analysis shared by lambda_handler and check_alerts_handler."""
    origin = geocode(origin_str)
    dest = geocode(dest_str)
    if not origin or not dest:
        return None, {"error": "Could not geocode locations", "statusCode": 404}

    route_points = interpolate_points(origin, dest, num_points=8)
    segments = []
    overall_risk = 0
    used_points = 0

    now_utc = datetime.now(timezone.utc)

    for pt in route_points:
        try:
            weather = get_weather_data(pt[0], pt[1])
            hourly = weather.get('hourly', {})
            # Open-Meteo with &timezone=auto returns local-hour aligned arrays;
            # fall back to UTC hour clamped safely if anything is off.
            curr_hour = now_utc.hour

            vis_m = safe_hourly_index(hourly.get('visibility'), curr_hour)
            hum = safe_hourly_index(hourly.get('relative_humidity_2m'), curr_hour)
            temp = safe_hourly_index(hourly.get('temperature_2m'), curr_hour)
            dew = safe_hourly_index(hourly.get('dew_point_2m'), curr_hour)

            if vis_m is None or hum is None or temp is None or dew is None:
                print(f"Incomplete weather at {pt}: {hourly}")
                continue

            visibility_km = vis_m / 1000.0
            risk = calculate_fog_risk(visibility_km, hum, temp, dew)

            segments.append({
                "lat": pt[0],
                "lon": pt[1],
                "risk": risk,
                "visibility_km": round(visibility_km, 2),
                "humidity": hum,
                "temperature": temp,
                "dew_point": dew,
            })
            overall_risk += risk
            used_points += 1
        except Exception as e:
            print(f"Weather error at {pt}: {e}")
            continue

    if used_points == 0:
        return None, {"error": "Failed to fetch weather data for the route", "statusCode": 500}

    avg_risk = overall_risk / used_points
    if avg_risk > 70:
        rec = "Dense Fog Warning: Postpone travel."
    elif avg_risk > 40:
        rec = "Hazy conditions. Drive with caution."
    else:
        rec = "Safe to drive now."

    best_departure = (datetime.now() + timedelta(hours=2)).strftime("%H:%M %p")

    result = {
        "origin": origin[2],
        "destination": dest[2],
        "avg_risk": round(avg_risk),
        "recommendation": rec,
        "segments": segments,
        "best_departure": best_departure,
        "risk_level": "high" if avg_risk > 70 else ("moderate" if avg_risk > 40 else "low"),
    }
    return result, None


def save_trip(body):
    """Persist a trip to DynamoDB. Returns (trip_id, error_or_None)."""
    trip_id = str(uuid.uuid4())
    table = dynamodb.Table(TRIPS_TABLE)

    item = {
        'tripId': trip_id,
        'origin': body.get('origin'),
        'destination': body.get('destination'),
        'email': body.get('email'),
        'riskThreshold': body.get('threshold', 75),
        'createdAt': datetime.now(timezone.utc).isoformat(),
    }

    try:
        table.put_item(Item=item)
    except Exception as e:
        print(f"DynamoDB put_item error: {e}")
        return None, {"error": "Failed to save trip", "statusCode": 500}

    return trip_id, None


def check_alerts_handler(event, context):
    """EventBridge-scheduled recheck: re-analyze saved trips and SNS-alert high risk."""
    table = dynamodb.Table(TRIPS_TABLE)

    # Paginated scan so trips beyond the first 1 MB page are not missed.
    trips = []
    last_key = None
    while True:
        scan_kwargs = {}
        if last_key:
            scan_kwargs['ExclusiveStartKey'] = last_key
        page = table.scan(**scan_kwargs)
        trips.extend(page.get('Items', []))
        last_key = page.get('LastEvaluatedKey')
        if not last_key:
            break

    alerted = 0
    for trip in trips:
        try:
            result, err = analyze_route(trip.get('origin'), trip.get('destination'))
            if err:
                print(f"Skipping trip {trip.get('tripId')}: {err['error']}")
                continue

            threshold = int(trip.get('riskThreshold', 75))
            if result['avg_risk'] > threshold and SNS_TOPIC_ARN:
                sns.publish(
                    TopicArn=SNS_TOPIC_ARN,
                    Message=(
                        f"FogRoute Alert: your trip from {result['origin']} to "
                        f"{result['destination']} has a fog risk of {result['avg_risk']}/100. "
                        f"{result['recommendation']}"
                    ),
                    Subject="FogRoute Fog Alert",
                )
                alerted += 1
        except Exception as e:
            print(f"Alert check error for trip {trip.get('tripId')}: {e}")
            continue

    return {"status": "checked", "count": len(trips), "alerted": alerted}


def lambda_handler(event, context):
    path = event.get('path')
    method = event.get('httpMethod')
    headers = {
        "Access-Control-Allow-Origin": "*",
        "Access-Control-Allow-Methods": "OPTIONS,POST,GET",
        "Access-Control-Allow-Headers": "Content-Type",
        "Content-Type": "application/json",
    }

    if method == 'OPTIONS':
        return {"statusCode": 200, "headers": headers}

    def respond(status_code, body_obj):
        return {"statusCode": status_code, "headers": headers, "body": json.dumps(body_obj)}

    if path == '/analyze-route' and method == 'POST':
        try:
            body = json.loads(event.get('body', '{}'))
        except json.JSONDecodeError:
            return respond(400, {"error": "Invalid JSON body"})

        origin_str = body.get('origin')
        dest_str = body.get('destination')

        if not origin_str or not dest_str:
            return respond(400, {"error": "Missing origin or destination"})

        result, err = analyze_route(origin_str, dest_str)
        if err:
            return respond(err.get("statusCode", 500), {"error": err["error"]})

        return respond(200, result)

    if path == '/trips' and method == 'POST':
        try:
            body = json.loads(event.get('body', '{}'))
        except json.JSONDecodeError:
            return respond(400, {"error": "Invalid JSON body"})

        if not body.get('origin') or not body.get('destination'):
            return respond(400, {"error": "Missing origin or destination"})

        trip_id, err = save_trip(body)
        if err:
            return respond(err.get("statusCode", 500), {"error": err["error"]})

        return respond(201, {"message": "Trip saved", "tripId": trip_id})

    return respond(404, {"error": "Not Found"})
