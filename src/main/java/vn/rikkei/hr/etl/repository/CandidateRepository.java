package vn.rikkei.hr.etl.repository;

import org.springframework.data.jpa.repository.JpaRepository;
import vn.rikkei.hr.etl.entity.Candidate;

/**
 * Repository Spring Data JPA cho thực thể Candidate.
 * Spring tự sinh implementation tại thời điểm khởi động ứng dụng;
 * không cần viết thêm SQL hay HQL cho các thao tác CRUD cơ bản.
 */
public interface CandidateRepository extends JpaRepository<Candidate, Long> {

    /**
     * Kiểm tra email đã tồn tại trong cơ sở dữ liệu chưa.
     * Spring Data JPA dịch tên phương thức thành câu lệnh
     * SELECT COUNT(*) > 0 FROM candidates WHERE email = ?1
     * để phát hiện hồ sơ trùng trước khi thực hiện lệnh INSERT,
     * tránh vi phạm ràng buộc unique trên cột email.
     */
    boolean existsByEmail(String email);
}
