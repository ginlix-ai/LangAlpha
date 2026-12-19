---
channel: congress.trades
summary: "US Congress members' stock trades from STOCK Act filings, by member, ticker or date · $0.001 + $0.0016/row"
aliases: [congress trades, congressional trading, congress insider trading, stock act, pelosi trades, politician trades, senator trades, ptr filings, 国会议员交易, 议员炒股, 国会交易]
inputs:
  Last_Name: {type: string}
  First_Name: {type: string}
  Stock_Symbol: {type: string}
  Start_Date: {type: string}
  End_Date: {type: string}
  Max_Results: {type: integer, required: true, minimum: 1, maximum: 50}
fields: [First_Name, Last_Name, House, State_District, Owner, Asset, Ticker, Asset_Type_Code, Transaction_Type, Date, Notification_Date, Amount_Range, DocID, Year]
---
What members of the House and Senate disclosed buying and selling, for a ticker, a member or a period.

- Billed $0.0016 per row plus $0.001 a run (10 rows cost $0.0174): `Max_Results` is required, at most 50. No rows, no charge.
- Filings lag the trade by days to weeks (the newest was 7 days old): `Date` is the trade, `Notification_Date` the filing.
- `Start_Date` and `End_Date` (YYYY-MM-DD) bound the trade date. Names and tickers are partial, case-insensitive matches.
- `Amount_Range` is a band, not a size. `Owner` SP is the spouse, JT joint, blank the member. `House` holds the chamber (House or Senate). Non-stock assets have an empty `Ticker`.
- `Transaction_Type` is P (purchase), S (sale), `S (partial)` or E (exchange). `State_District` is empty for senators; `DocID` is the filing's document id.

Inputs: {"Stock_Symbol": "NVDA", "Max_Results": 10}

Sample:
{"First_Name": "Maria Elvira", "Last_Name": "Salazar", "House": "House", "State_District": "FL27", "Owner": "", "Asset": "NVIDIA Corporation - Common Stock (NVDA) [ST]", "Ticker": "NVDA", "Asset_Type_Code": "ST", "Transaction_Type": "P", "Date": "2026-11-10", "Notification_Date": "2026-12-01", "Amount_Range": "$1,001 - $15,000", "DocID": "20037940", "Year": "2026"}

Checked 2026-12-17: 3 of 3 runs usable · 7.4 s · newest filing 7 days old · $0.0174 for 10 rows.
