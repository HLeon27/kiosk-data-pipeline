# Museum Dashboards

Tableau workbook `c27-hector-museum-dashboard.twb` (packaged copy: `.twbx`), built on the museum PostgreSQL database. It contains two dashboards for different stakeholders.

## Dashboards

### Requests dashboard (`screenshots/requests_dashboard.png`)
**Audience:** Head of Security and Visitor Safety.

Shows when and where visitors ask for help, split into **Assistance** and **Emergency** requests (`request_value` 0 and 1).
- **Assistance by Hour / Emergency by Hour:** request counts per hour of day, coloured by exhibition.
- **Assistance / Emergency Requests by Exhibition:** which exhibitions generate the most requests.
- **Requests per hour Heatmap:** request volume by hour, with an hour filter.
- **Date Range:** first and last request timestamps covered by the data.

Use it to plan security and staffing for peak hours and to find emergency hotspots.

### Ratings dashboard (`screenshots/ratings_dashboard.png`)
**Audience:** Exhibitions Manager.

Shows how visitors rate exhibitions (rating values 0–4).
- **Ratings by Exhibition:** number of ratings per exhibition, coloured by department.
- **Average Rating by Exhibition:** mean rating score per exhibition.
- **Exhibition Sentiment / Department Sentiment:** share of Liked (3–4) vs Disliked (0–1) ratings. Rating 2 is treated as neutral and excluded from the liked % calculation.
- **Exhibition Rating:** ratings and liked ratings per exhibition, with an exhibition filter.

Use it to see which exhibitions and departments are best and worst received.

## Data source
Tables in the `public` schema: `rating`, `rating_interaction`, `request`, `request_interaction`, `exhibition`, `department`, `floor`.

## Connecting to the database
1. Open the workbook in Tableau Desktop (or Tableau Server and edit the data source).
2. Go to **Data > Exhibition Ratings > Edit Connection**. The connector is **PostgreSQL**.
3. Enter:

| Field | Value |
|-------|-------|
| Server | `<DB_ENDPOINT>` |
| Port | `5432` |
| Database | `<DB_NAME>` |
| Authentication | Username and Password |
| Username | `<DB_USERNAME>` (or your own DB user) |
| Password | `<DB_PASSWORD>` (ask the project owner or check your secrets manager and never commit it) |
| SSL | Require SSL (`sslmode=require`) |

4. Click **Sign In**. Tableau does not store the password in the workbook, so you must re-enter it each time you open the workbook.

The RDS security group must allow inbound traffic on port 5432 from your IP address.

## Refreshing the data
The data source is a **live connection**, so dashboards read the database each time they load.
- **Tableau Desktop:** **Data > Refresh** (F5 / Cmd+R) or the refresh button on the toolbar.
- **Tableau Server:** reload the view with the refresh icon in the toolbar. The server's embedded credentials must be valid.
- **If you convert the source to an Extract:** use **Data > Extract > Refresh**. On Server, set a schedule under the data source's **Refresh Extracts** option.
- New data appears only after the pipeline has loaded it into the database. Run the pipeline first if needed.