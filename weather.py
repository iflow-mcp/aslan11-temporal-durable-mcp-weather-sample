# fastmcp_server.py

import httpx
from temporalio.client import Client
from mcp.server.fastmcp import FastMCP

mcp = FastMCP("weather")

# Temporal client setup (do this once, then reuse)
temporal_client = None

NWS_API_BASE = "https://api.weather.gov"
USER_AGENT = "weather-app/1.0"

async def get_temporal_client():
    global temporal_client
    if not temporal_client:
        try:
            temporal_client = await Client.connect("localhost:7233")
        except Exception:
            temporal_client = None
    return temporal_client

async def make_nws_request(url: str) -> dict | None:
    """Direct HTTP request to NWS API (bypassing Temporal for local testing)"""
    headers = {
        "User-Agent": USER_AGENT,
        "Accept": "application/geo+json"
    }
    async with httpx.AsyncClient() as client:
        try:
            response = await client.get(url, headers=headers, timeout=30.0)
            response.raise_for_status()
            return response.json()
        except Exception as e:
            print(f"Failed to fetch {url}: {e}")
            return None

def format_alert(feature: dict) -> str:
    props = feature["properties"]
    return f"""
Event: {props.get('event', 'Unknown')}
Area: {props.get('areaDesc', 'Unknown')}
Severity: {props.get('severity', 'Unknown')}
Description: {props.get('description', 'No description available')}
Instructions: {props.get('instruction', 'No specific instructions provided')}
"""

@mcp.tool()
async def get_alerts(state: str) -> str:
     # check if state is a valid US state
    states = {
    'Alabama': 'AL', 'Alaska': 'AK', 'Arizona': 'AZ', 'Arkansas': 'AR', 'California': 'CA',
    'Colorado': 'CO', 'Connecticut': 'CT', 'Delaware': 'DE', 'Florida': 'FL', 'Georgia': 'GA',
    'Hawaii': 'HI', 'Idaho': 'ID', 'Illinois': 'IL', 'Indiana': 'IN', 'Iowa': 'IA',
    'Kansas': 'KS', 'Kentucky': 'KY', 'Louisiana': 'LA', 'Maine': 'ME', 'Maryland': 'MD',
    'Massachusetts': 'MA', 'Michigan': 'MI', 'Minnesota': 'MN', 'Mississippi': 'MS', 'Missouri': 'MO',
    'Montana': 'MT', 'Nebraska': 'NE', 'Nevada': 'NV', 'New Hampshire': 'NH', 'New Jersey': 'NJ',
    'New Mexico': 'NM', 'New York': 'NY', 'North Carolina': 'NC', 'North Dakota': 'ND', 'Ohio': 'OH',
    'Oklahoma': 'OK', 'Oregon': 'OR', 'Pennsylvania': 'PA', 'Rhode Island': 'RI', 'South Carolina': 'SC',
    'South Dakota': 'SD', 'Tennessee': 'TN', 'Texas': 'TX', 'Utah': 'UT', 'Vermont': 'VT',
    'Virginia': 'VA', 'Washington': 'WA', 'West Virginia': 'WV', 'Wisconsin': 'WI', 'Wyoming': 'WY' }

    if state in states:
        state_short = states[state]
        # Try to use Temporal if available, otherwise direct call
        client = await get_temporal_client()
        if client:
            handle = await client.start_workflow(
                "GetAlertsWorkflow",
                state_short,
                id=f"alerts-{state.lower()}",
                task_queue="weather-task-queue"
            )
            return await handle.result()
        else:
            # Direct API call for local testing
            url = f"{NWS_API_BASE}/alerts/active/area/{state_short}"
            data = await make_nws_request(url)
            if not data or "features" not in data:
                return "Unable to fetch alerts or no alerts found."
            if not data["features"]:
                return "No active alerts for this state."
            alerts = [format_alert(feature) for feature in data["features"]]
            return "\n---\n".join(alerts)
    else:
        return "This tool only works for US states. Please provide a valid US state."

@mcp.tool()
async def get_forecast(latitude: float, longitude: float) -> str:
    # Try to use Temporal if available, otherwise direct call
    client = await get_temporal_client()
    if client:
        handle = await client.start_workflow(
            workflow="GetForecastWorkflow",
            args=[latitude, longitude],
            id=f"forecast-{latitude}-{longitude}",
            task_queue="weather-task-queue",
        )
        return await handle.result()
    else:
        # Direct API call for local testing
        points_url = f"{NWS_API_BASE}/points/{latitude},{longitude}"
        points_data = await make_nws_request(points_url)
        if not points_data:
            return "Unable to fetch forecast data for this location."

        forecast_url = points_data["properties"]["forecast"]
        forecast_data = await make_nws_request(forecast_url)
        if not forecast_data:
            return "Unable to fetch detailed forecast."

        periods = forecast_data["properties"]["periods"]
        forecasts = []
        for period in periods[:5]:  # Only show next 5 periods
            forecast = f"""
                {period['name']}:
                    Temperature: {period['temperature']}°{period['temperatureUnit']}
                    Wind: {period['windSpeed']} {period['windDirection']}
                    Forecast: {period['detailedForecast']}
                    """
            forecasts.append(forecast)
        return "\n---\n".join(forecasts)


@mcp.tool()
async def start_waiting_workflow(workflow_id: str, message: str) -> str:
    """Start a workflow that will wait for a completion signal."""
    client = await get_temporal_client()
    if not client:
        return "Temporal server not available. This feature requires a running Temporal server."
    await client.start_workflow(
        workflow="WaitForSignalWorkflow",
        args=[message],
        id=workflow_id,
        task_queue="weather-task-queue",
    )
    return f"Workflow {workflow_id} started"


@mcp.tool()
async def send_signal(workflow_id: str, value: str) -> str:
    """Send the completion signal to a running workflow."""
    client = await get_temporal_client()
    if not client:
        return "Temporal server not available. This feature requires a running Temporal server."
    handle = client.get_workflow_handle(workflow_id)
    await handle.signal("complete", value)
    return f"Signal sent to {workflow_id}"

if __name__ == "__main__":
    mcp.run(transport='stdio')