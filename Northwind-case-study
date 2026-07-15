
# **SaaS Usage Forecasting & Customer Interaction Scoring — Problem Brief**

## **1. Business Pain & Why It Matters**
My SaaS products face two persistent uncertainties that directly affect reliability, cost, and customer retention:

- **Unpredictable traffic spikes**: I cannot anticipate when a sudden influx of users will discover the product and overload the system. Over‑provisioning infrastructure wastes money; under‑provisioning risks outages, degraded performance, and churn.
- **Opaque feature engagement**: With thousands of users, manual inspection of activity logs is impossible. I lack visibility into which features drive value, which behaviors predict churn, and how customer experience evolves.

This creates operational risk and prevents confident scaling. Following the Northwind framing, this is a vague business pain that must be converted into a clear ML target and unit of prediction to drive decisions.

---

## **2. ML Suitability & Target Definition**
This problem is well‑suited for ML because it has:

- Historical, timestamped usage events  
- Numeric outcomes that can be forecasted  
- Labelable behavioral outcomes  
- Multi‑signal inputs (marketing, seasonality, product changes)

### **Forecasting Target**
- **Weekly predicted usage load** per product or per API endpoint.

### **Scoring Targets**
- **User engagement score** (high/medium/low)  
- **Churn‑risk probability**  
- **Feature affinity ranking**

### **Decisions Enabled**
- Autoscaling & capacity planning  
- Prioritization of feature improvements  
- Early churn‑risk intervention  
- Roadmap decisions grounded in real usage signals

---

## **3. Data Sources**
Consistent with Northwind’s emphasis on landing raw, messy, timestamped events into an S3 data lake:

- **Usage events**: logins, page views, API calls, feature interactions  
- **Subscription events**: trials, new subscriptions, cancellations  
- **Marketing signals**: campaign spend, acquisition channels  
- **Web traffic**: analytics intent signals  
- **Product calendar**: feature launches, outages, holidays

These will be ingested into a partitioned raw zone (e.g., `raw/usage/YYYY/MM/DD/HH/events.json`) before ETL.

---

## **4. ML Tasks**

### **A. Demand Forecasting (Regression)**
Predict weekly usage volume using features such as:

- Rolling averages  
- Marketing spend  
- Web traffic  
- Seasonality (week of year, holidays)  
- Product‑calendar flags (launch weeks, outage weeks)

### **B. Customer Interaction Scoring (Classification/Ranking)**
Generate per‑user scores for:

- Engagement  
- Churn risk  
- Feature affinity

These scores help identify friction points and opportunities for product improvement.

---

## **5. Success Metrics**
- **Forecasting**: RMSE on held‑out recent weeks; backtesting  
- **Scoring**: AUC for churn prediction; precision@K for high‑value users  
- **Business outcomes**:  
  - Reduced infrastructure cost  
  - Fewer outages during spikes  
  - Improved retention  
  - Clear visibility into feature performance

---

## **6. System Architecture (High-Level)**
Aligned with Northwind’s five stages of every production ML system — Acquisition → Storage/Prep → Training → Deployment → Monitoring:

1. **Data Acquisition** → S3 data lake  
2. **ETL & Feature Engineering** → Glue/Spark  
3. **Model Training & Tracking** → SageMaker (XGBoost or similar)  
4. **Deployment** → Real‑time inference endpoint  
5. **Monitoring & Drift Detection** → Automated retraining loop

This ensures the four system properties Northwind stresses: reproducibility, automation, observability, recoverability.

---

## **7. Why This Solves the Problem**
A forecasting + scoring pipeline transforms uncertainty into actionable intelligence:

- Predicts usage before it happens  
- Identifies which features matter most  
- Flags customers at risk of churn  
- Enables confident scaling without waste  
- Provides a self‑watching system that retrains as behavior changes

This embodies the Northwind principle: **a pipeline that runs reliably for years is a system, not a script.**
