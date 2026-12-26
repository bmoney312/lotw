import os
import sys
import json
import logging
import datetime
import boto3
from zoneinfo import ZoneInfo
from time import sleep
from lotw import get_current_week, get_all_paid_players, get_player
from lotw import get_standings, get_standings_full_name, get_current_year
from lotw import build_html, formatted_line, response, smtp_connect, smtp_send
from lotw import get_db_connection

# global variables
logger = logging.getLogger()
logger.setLevel(logging.INFO)
cloudwatch = boto3.client('cloudwatch')


def is_week_fully_started(conn, week):
    """
    Check if all games for the given week have kicked off.
    Returns True if all games have started, False if any games are upcoming.
    """
    time_now = datetime.datetime.now()
    with conn.cursor() as cur:
        # Query for any game in the current week where the kickoff time is in the future
        sql = "SELECT COUNT(*) FROM Games_" + str(get_current_year()) + " WHERE week = %s AND kickoff_time > %s"
        cur.execute(sql, (week, time_now))
        upcoming_games_count = cur.fetchone()[0]

    return upcoming_games_count == 0


def build_picks_html_row(rank, full_name, wins, losses, ats_points, streak, pick, highlight_row):
    """
    Build picks email table row with inline borders and cell padding for email clients.
    """
    cell_style = "border: 1px solid black; padding: 6px; text-align: left;"
    if highlight_row is True:
        table_row = """
<tr>
    <td style="{}"><b>{}</b></td>
    <td style="{}"><b>{}</b></td>
    <td style="{}"><b>{}</b></td>
    <td style="{}"><b>{}</b></td>
    <td style="{}"><b>{}</b></td>
    <td style="{}"><b>{}</b></td>
    <td style="{}"><b>{}</b></td>
</tr>
""".format(cell_style, rank, cell_style, full_name, cell_style, wins, cell_style, losses, cell_style, ats_points, cell_style, streak, cell_style, pick)
    else:
        table_row = """
<tr>
    <td style="{}">{}</td>
    <td style="{}">{}</td>
    <td style="{}">{}</td>
    <td style="{}">{}</td>
    <td style="{}">{}</td>
    <td style="{}">{}</td>
    <td style="{}">{}</td>
</tr>
""".format(cell_style, rank, cell_style, full_name, cell_style, wins, cell_style, losses, cell_style, ats_points, cell_style, streak, cell_style, pick)

    return table_row


def build_picks_email_head():
    """
    Build picks email head with left-justified header and centered card container layout styles.
    """
    html = """
<html>
<head>
    <meta http-equiv="Content-Type" content="text/html; charset=utf-8">
    <meta name="viewport" content="width=device-width, initial-scale=1.0">
    <link rel="stylesheet" href="https://maxcdn.bootstrapcdn.com/bootstrap/3.3.7/css/bootstrap.min.css">
    <style>
         body {
             margin: 0;
             padding: 0;
             width: 100% !important;
             background-color: #f6f6f6;
             font-family: "Arial", "Helvetica", sans-serif;
         }
         h4 {
             text-align: left;
             margin-top: 10px;
             margin-bottom: 20px;
         }
         table.picks-table {
             width: 100%;
             max-width: 600px;
             margin: 0 auto;
             border-collapse: collapse;
             border: 1px solid black;
         }
         table.picks-table th {
             border: 1px solid black;
             padding: 6px;
             text-align: left;
             background-color: lightgrey;
         }
         table.picks-table td {
             border: 1px solid black;
             padding: 6px;
             text-align: left;
         }
         .footer-logo {
             text-align: center;
             margin-top: 25px;
             margin-bottom: 15px;
         }
    </style>
</head>
"""
    return html


def build_picks_email_body(week, standings, current_picks, message, send_pick_summary, current_player_id, all_games_started):
    """
    Given database connection and current week, return centered body container for LOTW picks email.
    """
    # Open centered wrapper table and card container
    html = """<body>
<table role="presentation" border="0" cellpadding="0" cellspacing="0" width="100%" style="background-color: #f6f6f6;">
  <tr>
    <td align="center" style="padding: 20px 10px;">
      <!-- Centered Card Container -->
      <table role="presentation" border="0" cellpadding="0" cellspacing="0" width="100%" style="max-width: 650px; background-color: #ffffff; border-radius: 6px; padding: 20px;">
        <tr>
          <td>
            <p>{}</p><br>""".format(message)

    # adjust header for playoff rounds
    if week == 19:
        html += '<h4 style="text-align: left;">LOTW: WEEK {} PICKS (WILDCARD WEEKEND)</h4>\n'.format(week)
    elif week == 20:
        html += '<h4 style="text-align: left;">LOTW: WEEK {} PICKS (DIVISIONAL PLAYOFFS)</h4>\n'.format(week)
    elif week == 21:
        html += '<h4 style="text-align: left;">LOTW: WEEK {} PICKS (CONFERENCE CHAMPIONSHIPS)</h4>\n'.format(week)
    elif week == 22:
        html += '<h4 style="text-align: left;">LOTW: WEEK {} PICKS (SUPER BOWL)</h4>\n'.format(week)
    else:
        html += '<h4 style="text-align: left;">LOTW: WEEK {} PICKS</h4>\n'.format(week)

    html += """
<table class="picks-table" role="presentation" border="1" cellpadding="6" cellspacing="0" align="center" style="margin: 0 auto; border-collapse: collapse; width: 100%;">
<tr>
    <th style="background-color: lightgrey; border: 1px solid black; padding: 6px; text-align: left;">Rank</th>
    <th style="background-color: lightgrey; border: 1px solid black; padding: 6px; text-align: left;">Player</th>
    <th style="background-color: lightgrey; border: 1px solid black; padding: 6px; text-align: left;">Wins</th>
    <th style="background-color: lightgrey; border: 1px solid black; padding: 6px; text-align: left;">Losses</th>
    <th style="background-color: lightgrey; border: 1px solid black; padding: 6px; text-align: left;">ATS Points</th>
    <th style="background-color: lightgrey; border: 1px solid black; padding: 6px; text-align: left;">Streak</th>
    <th style="background-color: lightgrey; border: 1px solid black; padding: 6px; text-align: left;">Week {} Pick</th>
</tr>
""".format(week)

    rank = 1
    for row in standings:
        (player_id, last_name, first_name, past_titles, rookie, wins, losses, win_percentage, ats_points, streak) = row
        full_name = get_standings_full_name(first_name, last_name, past_titles, rookie)

        # highlight player's own pick
        highlight_row = False
        if player_id == current_player_id:
            highlight_row = True

        player_pick_data = current_picks.get(player_id)

        if player_pick_data is None:
            if send_pick_summary:
                if all_games_started:
                    # all games have started: No pick was ever submitted
                    pick_as_string = "<i>NO PICK</i>"
                else:
                    # all games not started yet, but summary requested: hide future picks
                    pick_as_string = "<i>&lt;hidden&gt;</i>"
            else:
                # Standard locked in picks email: skip players who did not pick games starting at this time
                rank += 1
                continue
        else:
            (pick, line) = player_pick_data
            if pick == "NOP" or pick is None:
                pick_as_string = "<i>NO PICK</i>"
            else:
                pick_as_string = "{} {}".format(pick, formatted_line(line))

        # no ranks yet in week 1
        if week == 1:
            rank_as_string = "-"
        else:
            rank_as_string = "{}".format(rank)

        html += build_picks_html_row(rank_as_string, full_name, wins, losses, ats_points, streak, pick_as_string, highlight_row)
        rank += 1

    html += """</table>
          </td>
        </tr>
      </table>
      <!-- End Centered Card Container -->
    </td>
  </tr>
</table>
</body></html>"""
    return html


def get_picks_at_kickoff_time(conn, week, lock_in_time, send_pick_summary):
    """
    return list of tuples containing picks that lock in at lock_in_time
    if send_pick_summary is True, fetch all picks

    return None if no picks match
    """
    year = get_current_year()
    picks_table = "Picks_{}".format(year)
    games_table = "Games_{}".format(year)

    select_statement = """
        SELECT p.player_id, p.pick,
               CASE
                   WHEN p.pick = g.home_team_id THEN g.home_team_line
                   WHEN p.pick = g.away_team_id THEN -g.home_team_line
                   ELSE NULL
               END AS line
        FROM {} p
        LEFT JOIN {} g
               ON g.week = %s AND (p.pick = g.home_team_id OR p.pick = g.away_team_id)
        WHERE p.week = %s
    """.format(picks_table, games_table)

    if send_pick_summary is True:
        select_statement += " AND p.lock_in_time IS NOT NULL AND p.lock_in_time < CURRENT_TIMESTAMP"
        params = (week, week)
    else:
        select_statement += " AND p.lock_in_time = %s"
        params = (week, week, lock_in_time)

    with conn.cursor() as cur:
        logger.debug("get_picks_at_kickoff_time(): SQL {}".format(select_statement))
        cur.execute(select_statement, params)
        rows = cur.fetchall()
        picks = {}
        for row in rows:
            (player_id, pick, line) = row
            picks[player_id] = (pick, line)

        logger.debug("get_picks_at_kickoff_time(): Found these picks at kickoff time {}: {}".format(lock_in_time, picks))
        return picks


def emit_emails_sent_metric(week, emails_sent_count, request_type=None):
    # Emit the metric emails_sent_count
    retval = False
    metric_data = [
        {
            'MetricName': 'PicksEmailsSent',
            'Dimensions': [
                {'Name': 'Year', 'Value': str(get_current_year())},
                {'Name': 'Week', 'Value': str(week)}
            ],
            'Value': emails_sent_count,
            'Unit': 'Count'
        }
    ]

    # Also emit ScheduledPicksEmailsSent when triggered by an EventBridge scheduled event
    if request_type == "Scheduled Event":
        metric_data.append({
            'MetricName': 'ScheduledPicksEmailsSent',
            'Dimensions': [
                {'Name': 'Year', 'Value': str(get_current_year())},
                {'Name': 'Week', 'Value': str(week)}
            ],
            'Value': emails_sent_count,
            'Unit': 'Count'
        })

    try:
        cloudwatch.put_metric_data(
            Namespace='lotw',
            MetricData=metric_data
        )
        logger.info(
            "Emitted metric(s) for count %s (scheduled=%s)",
            emails_sent_count,
            request_type == "Scheduled Event"
        )
        retval = True
    except Exception as e:
        logger.error("Failed to emit CloudWatch metric: {}".format(str(e)))

    return retval


def lambda_handler(event, context):
    """
    Email LOTW picks to each player at start of each game
    """

    logger.info("Received event: " + json.dumps(event, indent=2))

    request_type = event.get('detail-type')
    if request_type is None:
        logger.error("Unable to determine request type")
        sys.exit()

    # create lotw database connection
    try:
        conn = get_db_connection()
    except Exception as e:
        logger.error("ERROR: Could not connect to MySQL database: {}".format(str(e)))
        sys.exit()

    logger.info("SUCCESS: Connection to MySQL database succeeded")

    # initialize variables
    mail_username = os.environ['mail_username']
    mail_password = os.environ['mail_password']
    mail_host = os.environ['mail_host']
    mail_port = os.environ['mail_port']
    mail_from = '"Brendan Connell" <bmoney312@gmail.com>'

    # --- Retry Configuration ---
    try:
        MAX_RETRIES = int(os.environ.get('SMTP_RETRIES', 5))
    except ValueError:
        MAX_RETRIES = 5

    try:
        RETRY_SLEEP_SECONDS = int(os.environ.get('SMTP_RETRY_SLEEP', 15))
    except ValueError:
        RETRY_SLEEP_SECONDS = 15
    # --- End Retry Configuration ---

    # take single player_id as input if provided
    player_id = os.environ.get('player_id')
    start_with_player_id = os.environ.get('start_with_player_id')

    if start_with_player_id:
        start_with_player_id = int(start_with_player_id)
        logger.info("Starting with player_id {}".format(start_with_player_id))

    # determine current week
    week = os.environ.get('week')

    if week is None:
        week = get_current_week(conn)

    if week is None:
        logger.error("ERROR: Unable to determine current week!")
        sys.exit()
    else:
        week = int(week)

    send_pick_summary = os.environ.get('send_pick_summary')
    if send_pick_summary is not None:
        if send_pick_summary == 'True':
            send_pick_summary = True
        else:
            send_pick_summary = False
    else:
        send_pick_summary = False

    logger.debug("send_pick_summary is {}".format(send_pick_summary))

    # current time, set second and microsecond to 0 to match kickoff times
    raw_time = datetime.datetime.now()
    adjusted_minute = raw_time.minute - (raw_time.minute % 5)
    time_now = raw_time.replace(minute=adjusted_minute, second=0, microsecond=0)

    # Check for optional override_day, override_hour, and override_minute environment variables
    override_day_raw = os.environ.get('override_day')
    override_hour_raw = os.environ.get('override_hour')
    override_minute_raw = os.environ.get('override_minute')

    has_override_day = override_day_raw is not None and override_day_raw.strip() != ''
    has_override_hour = override_hour_raw is not None and override_hour_raw.strip() != ''
    has_override_minute = override_minute_raw is not None and override_minute_raw.strip() != ''

    overrides_provided = [has_override_day, has_override_hour, has_override_minute]
    if any(overrides_provided) and not all(overrides_provided):
        error_msg = "ERROR: override_day, override_hour, and override_minute must all be provided together."
        logger.error(error_msg)
        conn.close()
        return response(400, 'text/html', build_html(error_msg))

    if all(overrides_provided):
        try:
            override_day = int(override_day_raw.strip())
            override_hour = int(override_hour_raw.strip())
            override_minute = int(override_minute_raw.strip())
        except ValueError:
            error_msg = "ERROR: override_day, override_hour, and override_minute must be valid integers."
            logger.error(error_msg)
            conn.close()
            return response(400, 'text/html', build_html(error_msg))

        if not (1 <= override_day <= 31) or not (0 <= override_hour <= 23) or not (0 <= override_minute <= 59):
            error_msg = "ERROR: override_day must be 1-31, override_hour must be 0-23, and override_minute must be 0-59."
            logger.error(error_msg)
            conn.close()
            return response(400, 'text/html', build_html(error_msg))

        try:
            override_time = raw_time.replace(
                day=override_day,
                hour=override_hour,
                minute=override_minute,
                second=0,
                microsecond=0
            )
        except ValueError as e:
            error_msg = "ERROR: Invalid override date/time ({}): {}".format(
                f"day={override_day}, hour={override_hour}, minute={override_minute}", str(e)
            )
            logger.error(error_msg)
            conn.close()
            return response(400, 'text/html', build_html(error_msg))

        # Only allow overriding to a day:hour:minute strictly before the current time
        if override_time >= raw_time:
            error_msg = (
                "ERROR: Override time ({}) must be before the current time ({}). "
                "Cannot send picks for upcoming games."
            ).format(override_time, raw_time)
            logger.error(error_msg)
            conn.close()
            return response(400, 'text/html', build_html(error_msg))

        time_now = override_time
        logger.info("Overriding time_now with override_day={}, override_hour={}, override_minute={} -> {}".format(
            override_day, override_hour, override_minute, time_now
        ))

    # set pick deadline to current (or overridden) time
    pick_deadline = time_now

    logger.info("Current week set to {}".format(week))
    logger.info("Current time is {}".format(time_now))
    logger.info("Pick deadline is {}".format(pick_deadline))

    players = []
    if request_type == "Scheduled Event":
        players = get_all_paid_players(conn)
        event_type = event.get('resources')
        email_pick_summary_arn = "arn:aws:events:us-west-2:062043405251:rule/Email_Pick_Summary"
        if event_type is not None:
            if event_type[0] == email_pick_summary_arn:
                send_pick_summary = True
    elif request_type == "manual_run":
        if player_id is not None:
            players = get_player(conn, int(player_id))
        else:
            players = get_all_paid_players(conn)
    elif request_type == "test":
        players = get_player(conn, int(1))
    else:
        logger.error("Invalid request type {}".format(request_type))
        sys.exit()

    logger.info("Request type is {}".format(request_type))
    logger.info("Players {}".format(players))

    if send_pick_summary is True:
        commish_message = "All locked in week {} picks given below.  Good luck! -BMC<br>".format(week)
        logger.info("Sending full pick summary")
    else:
        commish_message = "The picks below are now <b>locked in</b>. Good luck! -BMC<br>"

        # add Thursday night special message
        weekday = time_now.astimezone(ZoneInfo("America/New_York")).weekday()
        hour = time_now.hour  # hour in UTC, Thursday night is Friday morning UTC
        if (weekday == 3) and (hour < 4):
            commish_message = "The following players like the Thursday night special. " + commish_message

    # get standings and current picks
    standings = get_standings(conn)
    player_picks = get_picks_at_kickoff_time(conn, week, pick_deadline, send_pick_summary)
    logger.debug("player_picks: {}".format(player_picks))

    # Determine if the full slate has started
    all_games_started = is_week_fully_started(conn, week)

    # initialize emails sent metric counter
    emails_sent_count = 0

    # exit gracefully if there are no picks to send
    if len(player_picks) == 0:
        conn.close()
        emit_emails_sent_metric(week, emails_sent_count, request_type)
        logger.info("No picks found that locked in at {}. Exiting. [200]".format(pick_deadline))
        return response(200, 'text/html', build_html("No picks found that locked in at {}".format(pick_deadline)))

    # connect to SMTP relay
    smtp_relay = smtp_connect(mail_host, mail_port, mail_username, mail_password)

    if smtp_relay is None:
        logger.error("Error establishing SMTP connection with {}".format(mail_host))
        sys.exit()

    # send email to each player
    for row in players:
        (player_id, player_email, last_name, first_name, titles, is_rookie) = row
        logger.info("Working on player {} {} {} {}".format(player_id, first_name, last_name, player_email))

        # skip players less than start_with_player_id
        if start_with_player_id is not None and request_type != "test":
            if player_id < start_with_player_id:
                logger.info("Skipping player {} which is less than start_with_player_id {}".format(player_id, start_with_player_id))
                continue

        # build email body for this player
        picks_email_body = build_picks_email_body(week, standings, player_picks, commish_message, send_pick_summary, player_id, all_games_started)
        mail_body = build_picks_email_head() + picks_email_body

        mail_to = (player_email, 'bmoney312@lock-of-the-week.com')
        mail_subject = "lotw: week {} picks".format(week)

        # adjust subject for playoff rounds
        if week == 19:
            mail_subject = "lotw: week {} picks (wildcard weekend)".format(week)
        elif week == 20:
            mail_subject = "lotw: week {} picks (divisional playoffs)".format(week)
        elif week == 21:
            mail_subject = "lotw: week {} picks (conference championships)".format(week)
        elif week == 22:
            mail_subject = "lotw: week {} picks (super bowl)".format(week)

        # --- Send email with retry logic ---
        email_sent_successfully = False
        for attempt in range(MAX_RETRIES):
            email_result = smtp_send(smtp_relay, mail_subject, mail_body, mail_to, mail_from)

            if email_result is True:
                logger.info("Email sent successfully to player {} {} on attempt {}".format(player_id, player_email, attempt + 1))
                email_sent_successfully = True
                emails_sent_count += 1
                break  # Exit retry loop on success
            else:
                logger.error("Email failed to player {} {} on attempt {}".format(player_id, player_email, attempt + 1))
                if attempt <= MAX_RETRIES:
                    logger.info("Sleeping for {} seconds before retry...".format(RETRY_SLEEP_SECONDS))
                    smtp_relay.close()
                    sleep(RETRY_SLEEP_SECONDS)

                    # Reconnect to SMTP relay
                    smtp_relay = None
                    smtp_relay = smtp_connect(mail_host, mail_port, mail_username, mail_password)

                    if smtp_relay is None:
                        logger.error("Error re-establishing SMTP connection with {}. Stopping retries for this player.".format(mail_host))
                        break  # Break retry loop if reconnect fails
                else:
                    logger.error("All {} retry attempts failed for player {} {}".format(MAX_RETRIES, player_id, player_email))

        # If all retries failed, log and handle
        if not email_sent_successfully:
            logger.error("Aborting email send for player {} {} after all retries.".format(player_id, player_email))

            if smtp_relay is None:
                logger.error("SMTP connection is dead.")
            else:
                logger.info("Closing connection to SMTP relay.")
                smtp_relay.close()

            # close database connection
            conn.close()

            # return error if all players do not receive email
            emit_emails_sent_metric(week, emails_sent_count, request_type)
            logger.info("Picks for week {} send failed for player {} after {} attempts. Aborting.".format(week, player_id, MAX_RETRIES))
            raise RuntimeError("Picks for week {} send failed for player {} after {} attempts. Aborting.".format(week, player_id, MAX_RETRIES))

        # Gentle pacing
        sleep(2)

    # Emit the metric emails_sent_count
    emit_emails_sent_metric(week, emails_sent_count, request_type)

    # close database connection
    conn.close()

    # close SMTP relay connection
    smtp_relay.close()

    # return result
    logger.info("Picks for week {} sent successfully to {} players.".format(week, emails_sent_count))
    return response(200, 'text/html', build_html("Picks for week {} sent successfully to {} players.".format(week, emails_sent_count)))
