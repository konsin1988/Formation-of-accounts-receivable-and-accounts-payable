# Creation of statistics on accounts payable and receivable

Task: there is an unloading from 1C with balances and movements in an excel file. It is updated every day. It is necessary to create a DAG in Airflow, which will take data daily, compare it with what is already in the database, and load unique values ​​into the database. In the Postgres database there is a table with movements, from which a materialized view is deployed, which contains balances for each day.

> The ultimate goal: to create dashboards for the distribution of debts over a period, with the ability to filter.

- The code sketches are made in a jupyter notebook. Then, first, a table with the balances at the beginning of the year is formed, and then all the movements are loaded into it.

- The next step is to create a materialized view in postgresql and create a trigger for auto-update after changing the main table.

- After this, you can start building dashboards in the metabase (the task of the finance department employee).

- In parallel, the last step is to create a dag in airflow, which automates the process of updating the main table in postgresql.

### As a result, the dashboards look like this:
##### (Sensitive data hidden)

![Alt text](./img/img_1.PNG?raw=true)
![Alt text](./img/img_2.PNG?raw=true)
![Alt text](./img/img_3.PNG?raw=true)
![Alt text](./img/img_4.PNG?raw=true)
![Alt text](./img/img_5.PNG?raw=true)
![Alt text](./img/img_6.PNG?raw=true)
