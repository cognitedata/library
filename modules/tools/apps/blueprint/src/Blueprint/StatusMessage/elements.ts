import styled from "styled-components";

export const StatusMessageWrapper = styled.div`
  width: 100%;
  display: flex;
  align-items: center;
  justify-content: center;
  flex-direction: column;
  padding: 40px;
  
  .image {
    font-size: 48px;
    color: #6b7280;
    margin-bottom: 16px;
  }
  
  .message {
    font-size: 16px;
    color: #9ca3af;
    margin-top: 8px;
    font-weight: 500;
  }
`;
