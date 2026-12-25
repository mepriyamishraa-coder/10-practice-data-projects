# Project 6: Hospital appointments and waiting time

**Practice project. All data is invented.** Industry: Healthcare. New skill here: Date and time functions, time difference, grouping by ranges.

## Problem → Tools → Role → Result

- **Problem:** Patients wait too long, and many people book an appointment but do not come.
- **Tools:** SQL, Python, PySpark, Databricks, ETL, Power BI
- **Role:** Calculate the waiting time in minutes, find the busy hours, and compare no-shows with how early people book.
- **Result:** The hospital can plan more staff for busy hours and send reminders to the right patients.

**What the sample data shows:** In the sample data, waiting is longest at 10 and 11 AM, around 38 minutes. People who book 15 or more days before miss 28.8% of appointments, compared with 6.1% for 0 to 2 days.

## Speak these lines

1. "This is a practice project on hospital appointments, using sample data and no real patient data."
2. "I used PySpark date and time functions to calculate waiting time and no-show percentage."
3. "It showed the busy hours and the bookings that need a reminder call."

## A follow-up question

**Interviewer:** How do you handle private data such as patient names?

**You:** "I use only an id, not the name or phone number. I also keep only the columns that the report needs."

## Vocab

- **No-show** (बुक करके न आना): "The no-show rate is high for early bookings."
- **Reminder** (याद दिलाना): "We send a reminder one day before."
- **Peak hours** (सबसे व्यस्त समय): "10 AM is a peak hour."

**Memory line: Busy hour needs staff, early booking needs a reminder.**

Repeat it 3 times looking, 2 times without looking, then once with your own example.

## Files

- `raw_data/`: messy input files (`hosp_appointments.csv`, `hosp_doctors.csv`)
- `databricks_notebook.py`: the full pipeline, bronze to silver to gold. Import it into Databricks.
- `sql_analysis.sql`: three business questions with SQL answers
- `gold_data/`: the finished tables, ready for Power BI
- `powerbi_steps.md`: measures, visuals and the numbers you should get
- `practice_questions.md`: four questions for you to solve
- `dashboard_preview.png`: how the finished page can look
