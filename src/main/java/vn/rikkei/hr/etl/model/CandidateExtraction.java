package vn.rikkei.hr.etl.model;

import java.util.List;

/**
 * Record bất biến đại diện cho kết quả bóc tách thông tin từ một CV văn bản thô.
 *
 * Lý do chọn record thay vì class thông thường: record có ngữ nghĩa giá trị,
 * bất biến sau khi khởi tạo, và BeanOutputConverter của Spring AI hỗ trợ
 * deserialize JSON vào record thông qua constructor canonical.
 *
 * Lý do dùng Integer (kiểu bọc) thay vì int (nguyên thủy) cho yearsExperience:
 * khi mô hình ngôn ngữ không tìm thấy thông tin số năm kinh nghiệm trong CV,
 * nó sẽ trả về null cho trường này. Nếu dùng int nguyên thủy, Jackson sẽ
 * tự động gán giá trị mặc định 0, khiến hệ thống nhầm đây là ứng viên mới ra
 * trường thực sự chứ không phải trường hợp thiếu dữ liệu. Dùng Integer cho
 * phép phân biệt rõ hai trạng thái: "0 năm kinh nghiệm" và "không rõ".
 */
public record CandidateExtraction(
        String fullName,
        String phone,
        String email,
        List<String> skills,
        Integer yearsExperience
) {}
