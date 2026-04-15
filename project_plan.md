![Phase 1,2](pharse_1_2.png)
![Phase 3,4](phase_3_4.png)

Roadmap chia làm 4 phase trong **8 tuần**, thiết kế để Larry tận dụng tối đa hạ tầng Proxmox + stack sẵn có.

---

**Một vài lưu ý thực tế:**

Phase 1 và 2 là phần nặng nhất — nếu chưa dùng PySpark bao giờ, có thể mất thêm 1–2 ngày setup Spark standalone trên Docker. Nên ưu tiên dùng `pyspark` trực tiếp trong Python script trước khi đưa vào cluster mode.

Với dữ liệu telecom giả lập, Larry có thể tham khảo dataset công khai của ITU hoặc tự viết generator với `faker` + `numpy` để sinh KPI realistic (latency phân phối log-normal, packet loss theo Poisson, v.v.) — nhìn sẽ thuyết phục hơn random thuần.

Phase 3 là phần "đập vào mắt" nhất khi demo cho HR/tech lead — nên đầu tư vào Superset dashboard cho đẹp, vì VTIT làm hệ thống giám sát mạng viễn thông đúng như JD mô tả.

Muốn mình tạo chi tiết hơn cho phase nào không?